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

#pragma once

#include <array>
#include <cstdint>
#include <string>
#include <string_view>

#include "include/buffer.h"
#include "include/encoding.h" // for WRITE_CLASS_ENCODER()
#include "include/msgr.h" // for CEPH_ENTITY_*

class entity_name_t;
namespace ceph { class Formatter; }

using namespace std::literals::string_view_literals;


/* Represents a Ceph entity name.
 *
 * For example, mds.0 is the name of the first metadata server.
 * client
 */

// 认证主体由数值类型和字符串标识确定，另存一份供输出使用的全名。
struct EntityName
{
  // 默认主体类型为零，标识和全名均为空。
  EntityName() = default;
  // 只指定类型时标识为星号，此构造路径没有填充全名缓存。
  explicit EntityName(entity_type_t t) : type(t), id("*"sv) {}

  // 在缓冲区尾部依次追加类型和标识，不传全名缓存。
  void encode(ceph::buffer::list& bl) const;
  // 从迭代器读取两项后重建缓存，读取失败可抛出缓冲区异常。
  void decode(ceph::buffer::list::const_iterator& bl);
  void dump(ceph::Formatter *f) const;
  static std::list<EntityName> generate_test_instances();
  // 返回对象持有的全名引用。
  const std::string& to_str() const;
  // 字符指针借用全名存储，修改后可能失效。
  const char *to_cstr() const;
  // 以首个点分隔类型和标识，无法识别类型时返回假。
  bool from_str(std::string_view s);
  // 已有数值类型时直接保存标识并刷新全名。
  void set(entity_type_t type_, std::string_view id_);
  // 文本类型须命中名称表，失败时保留原主体。
  int set(std::string_view type_, std::string_view id_);
  // 只改变类型，标识沿用原值。
  void set_type(entity_type_t type_);
  // 按文本替换类型，返回零或负的参数错误码。
  int set_type(std::string_view type);
  // 替换标识并按当前类型重建全名。
  void set_id(std::string_view id_);

  // 仅提供类型这一段的零结尾名称。
  const char* get_type_str() const;

  // 返回协议中的数值类型，以下分类均按编号精确相等判断。
  entity_type_t get_type() const { return type; }
  // 判断主体是否属于对象存储守护进程。
  bool is_osd() const { return get_type() == CEPH_ENTITY_TYPE_OSD; }
  // 判断主体是否属于管理器。
  bool is_mgr() const { return get_type() == CEPH_ENTITY_TYPE_MGR; }
  // 判断主体是否属于元数据服务器。
  bool is_mds() const { return get_type() == CEPH_ENTITY_TYPE_MDS; }
  // 按客户端类型识别主体，不要求使用默认标识。
  bool is_client() const { return get_type() == CEPH_ENTITY_TYPE_CLIENT; }
  // 判断主体是否属于监视器。
  bool is_mon() const { return get_type() == CEPH_ENTITY_TYPE_MON; }

  // 返回不含点号和标识的类型名视图。
  std::string_view get_type_name() const;
  // 借出对象中保存的标识部分。
  const std::string &get_id() const;
  // 只检查标识是否为 admin。
  bool has_default_id() const;

  // 列出文本设置接口可接受的类型。
  static std::string get_valid_types_as_str();
  // 未知名称映射到 ANY 哨兵值。
  static entity_type_t str_to_ceph_entity_type(std::string_view);
  // 反查名称，表外编号返回问号占位串。
  static std::string_view ceph_entity_type_to_str(entity_type_t type);

  // 按类型和标识排序，缓存内容不影响键的位置。
  friend bool operator<(const EntityName& a, const EntityName& b);
  // 通过全名缓存写入流。
  friend std::ostream& operator<<(std::ostream& out, const EntityName& n);

  // 只比较协议传输的两个字段，缓存差异不影响主体相等性。
  bool operator==(const EntityName& rhs) const noexcept {
    return type == rhs.type && id == rhs.id;
  }

private:
  // 零表示尚未指定具体类型。
  entity_type_t type = 0;
  // 独立保存标识，允许其中继续出现点号。
  std::string id;
  // 保存设置操作生成的全名，编码和比较都直接使用原字段。
  std::string type_id;
};

// 为认证消息提供调用成员编解码函数的通用重载。
WRITE_CLASS_ENCODER(EntityName)
