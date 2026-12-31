// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2011 New Dream Network
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "common/entity_name.h"
#include "common/ceph_strings.h"
#include "common/Formatter.h"

#include <sstream>
#include <string>
#include <string_view>
#include <vector>

using std::string;
using namespace std::literals::string_view_literals;

// 将认证主体追加到消息缓冲区，只传类型和标识两部分。
void EntityName::encode(ceph::buffer::list& bl) const
{
  using ceph::encode;
  {
    // 固定用三十二位无符号整数传输类型，避免本地类型宽度影响后续字段位置。
    uint32_t _type = type;
    encode(_type, bl);
  }
  // 标识按字符串编码，初始认证消息据其长度定位后面的全局编号。
  encode(id, bl);
}

// 从当前迭代器位置读取一个实体名，解码异常由外层消息处理者接收。
void EntityName::decode(ceph::buffer::list::const_iterator& bl)
{
  using ceph::decode;
  std::string id_;
  uint32_t _type;
  // 按发送顺序先读类型再读标识，任一读取失败都尚未修改实体成员。
  decode(_type, bl);
  decode(id_, bl);
  // 两项齐备后统一更新名称缓存，这条路径不经过文本类型表校验。
  set(static_cast<entity_type_t>(_type), id_);
}

using namespace std::string_literals;
// 文本解析和反向查表共享这些类型名，表外名称不会被文本设置接口接受。
static const std::vector<std::pair<entity_type_t, std::string>> STR_TO_ENTITY_TYPE = {
  { CEPH_ENTITY_TYPE_AUTH, "auth"s },
  { CEPH_ENTITY_TYPE_MON, "mon"s },
  { CEPH_ENTITY_TYPE_OSD, "osd"s },
  { CEPH_ENTITY_TYPE_MDS, "mds"s },
  { CEPH_ENTITY_TYPE_MGR, "mgr"s },
  { CEPH_ENTITY_TYPE_CLIENT, "client"s },
};

void EntityName::dump(ceph::Formatter *f) const {
  f->dump_int("type", type);
  f->dump_string("type_str", get_type_name());
  f->dump_string("id", id);
}

std::list<EntityName> EntityName::generate_test_instances() {
  std::list<EntityName> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().set_type(CEPH_ENTITY_TYPE_OSD);
  ls.back().set_id("0");
  ls.emplace_back();
  ls.back().set_type(CEPH_ENTITY_TYPE_MDS);
  ls.back().set_id("a");
  return ls;
}

// 直接借出已拼好的全名，调用时不重新组合字段。
const std::string& EntityName::to_str() const {
  return type_id;
}

// 返回缓存持有的字符指针，修改名称后应重新获取。
const char* EntityName::to_cstr() const {
  return type_id.c_str();
}

// 将带类型前缀的文本拆成认证主体，解析失败保留原值。
bool EntityName::from_str(std::string_view s) {
  // 只按第一个点切分，后续的点属于标识本身。
  size_t pos = s.find('.');

  // 缺少分隔符时无法区分类型和标识。
  if (pos == string::npos)
    return false;

  // 两段视图借用输入文本，末尾的点允许产生空标识。
  auto type_ = s.substr(0, pos);
  auto id_ = s.substr(pos + 1);
  // 文本设置接口用零表示成功，这里转换为布尔结果。
  if (set(type_, id_))
    return false;
  return true;
}

// 以数值类型和标识为准重建全名缓存。
void EntityName::set(entity_type_t type_, std::string_view id_) {
  // 将标识保存在对象内，调用结束后不依赖外部输入的存储。
  type = type_;
  id = id_;

  // 类型非零时按标准类型名、点号和标识组成完整名称。
  if (type) {
    std::ostringstream oss;
    oss << ceph_entity_type_name(type_) << "." << id_;
    type_id = oss.str();
  } else {
    // 类型为零时清空展示名，已保存的标识仍可供以后设置类型使用。
    type_id.clear();
  }
}

// 先校验文本类型，成功后才替换当前主体。
int EntityName::set(std::string_view type_, std::string_view id_) {
  auto t = str_to_ceph_entity_type(type_);
  // 查表未命中以 ANY 表示，向调用者返回负的 EINVAL。
  if (t == CEPH_ENTITY_TYPE_ANY)
    return -EINVAL;
  // 交给数值重载同步更新两个字段和缓存。
  set(t, id_);
  return 0;
}

// 仅更换数值类型，沿用原标识重新组合全名。
void EntityName::set_type(entity_type_t type_) {
  set(type_, id);
}

// 保留标识并透传类型名校验结果。
int EntityName::
set_type(std::string_view type_)
{
  return set(type_, id);
}

// 修改标识也必须刷新缓存，避免全名仍指向先前主体。
void EntityName::set_id(std::string_view id_) {
  set(type, id_);
}

// 返回公共类型命名函数提供的字符串，不包含实体标识。
const char* EntityName::get_type_str() const {
  return ceph_entity_type_name(type);
}

// 以只读视图提供同一类型名称，无需拷贝字符。
std::string_view EntityName::get_type_name() const {
  return ceph_entity_type_name(type);
}

// 借出标识成员，调用方若要保留旧值需自行复制。
const std::string &EntityName::get_id() const {
  return id;
}

// 默认值判断只比较标识是否为 admin，不校验实体类型或权限。
bool EntityName::has_default_id() const {
  return (id == "admin");
}

// 按解析表中的顺序列出可接受的类型名。
std::string EntityName::get_valid_types_as_str() {
  std::ostringstream out;
  size_t i;
  // 逐项追加名称，分隔符只出现在相邻两项之间。
  for (i = 0; i < STR_TO_ENTITY_TYPE.size(); ++i) {
    if (i > 0) {
      out << ", ";
    }
    out << STR_TO_ENTITY_TYPE[i].second;
  }
  return out.str();
}

// 将文本类型精确映射为协议编号。
entity_type_t EntityName::str_to_ceph_entity_type(std::string_view s)
{
  auto l = [s](const auto& p) {
    // 按原字符比较，大小写或额外空白都会影响匹配。
    return s == p.second;
  };
  auto it = std::find_if(STR_TO_ENTITY_TYPE.begin(), STR_TO_ENTITY_TYPE.end(), std::move(l));
  // 未命中返回哨兵值，交给文本设置接口决定是否接受。
  if (it == STR_TO_ENTITY_TYPE.end()) {
    return CEPH_ENTITY_TYPE_ANY;
  } else {
    return it->first;
  }
}

// 反向查找返回指向静态表或字符串字面量的视图。
std::string_view EntityName::ceph_entity_type_to_str(entity_type_t type)
{
  auto l = [type](const auto& p) {
    return type == p.first;
  };
  // 以数值编号查找对应名称，未知编号统一显示为三个问号。
  auto it = std::find_if(STR_TO_ENTITY_TYPE.begin(), STR_TO_ENTITY_TYPE.end(), std::move(l));
  if (it == STR_TO_ENTITY_TYPE.end()) {
    return "???"sv;
  } else {
    return it->second;
  }
}

// 有序容器先按类型编号排序，同类再按标识的字典序排序。
bool operator<(const EntityName& a, const EntityName& b)
{
  return (a.type < b.type) || (a.type == b.type && a.id < b.id);
}

// 复用缓存的全名输出，避免另行拼接出不同表示。
std::ostream& operator<<(std::ostream& out, const EntityName& n)
{
  return out << n.to_str();
}
