// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2019 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

/* N.B., this header defines fundamental serialized types.  Do not
 * include files which can only be compiled in radosgw or OSD
 * contexts (e.g., rgw_sal.h, rgw_common.h) */

#pragma once

#include <iosfwd>
#include <string>
#include <variant>
#include <fmt/format.h>

#include "common/Formatter.h"

// strong typedef to std::string
// 让所有者变体能区分账户号和普通用户标识。
struct rgw_account_id : std::string {
  // 沿用字符串的构造方式，格式有效性由调用方校验。
  using std::string::string;
  // 允许从字符串直接更新账户号。
  using std::string::operator=;
  // 从已有字符串显式构造账户类型。
  explicit rgw_account_id(const std::string& s) : std::string(s) {}
};
// 以字符串字段输出账户号。
void encode_json_impl(const char* name, const rgw_account_id& id, Formatter* f);
// 从 JSON 字段恢复强类型账户号。
void decode_json_obj(rgw_account_id& id, JSONObj* obj);

// 用户标识同时包含租户、命名空间和本地标识。
struct rgw_user {
  // note: order of member variables matches the sort order of operator<=>
  // 排序先比较租户，空值表示没有租户前缀。
  std::string tenant;
  // 同一租户内再按命名空间区分身份。
  std::string ns;
  // 最后比较本地标识，判空也只看这一段。
  std::string id;

  // 默认构造的三个字符串均为空。
  rgw_user() {}
  // 从外部文本解析限定名。
  explicit rgw_user(const std::string& s) {
    from_str(s);
  }
  // 参数顺序为租户、标识、命名空间，与成员排序顺序不同。
  rgw_user(const std::string& tenant, const std::string& id, const std::string& ns="")
    : tenant(tenant),
      ns(ns),
      id(id) {
  }
  // 接管临时字符串时仍按同一参数顺序解释。
  rgw_user(std::string&& tenant, std::string&& id, std::string&& ns="")
    : tenant(std::move(tenant)),
      ns(std::move(ns)),
      id(std::move(id)) {
  }

  // 二进制格式为兼容旧记录先存租户和标识，再追加命名空间。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 1, bl);
    encode(tenant, bl);
    encode(id, bl);
    encode(ns, bl);
    ENCODE_FINISH(bl);
  }
  // 按版本恢复用户标识，不能按成员声明顺序读取。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(tenant, bl);
    decode(id, bl);
    // 第一版没有命名空间，读取时不会改写已有的命名空间成员。
    if (struct_v >= 2) {
      decode(ns, bl);
    }
    DECODE_FINISH(bl);
  }

  // 根据可用的限定段生成用户文本标识。
  void to_str(std::string& str) const {
    // 有租户时始终输出租户前缀。
    if (!tenant.empty()) {
      // 仅在命名空间非空时采用三段表示。
      if (!ns.empty()) {
        str = tenant + '$' + ns + '$' + id;
      } else {
        // 省略空命名空间，保持旧式两段格式。
        str = tenant + '$' + id;
      }
    } else if (!ns.empty()) {
      // 没有租户时保留开头的分隔符，避免命名空间被误读为租户。
      str = '$' + ns + '$' + id;
    } else {
      // 两个限定段都为空时只输出本地标识。
      str = id;
    }
  }

  // 复用对象前同时清空全部限定段和标识。
  void clear() {
    tenant.clear();
    id.clear();
    ns.clear();
  }

  // 只有租户或命名空间而没有本地标识时仍视为空用户。
  bool empty() const {
    return id.empty();
  }

  // 为需要独立字符串的调用者复用同一套拼接规则。
  std::string to_str() const {
    std::string s;
    to_str(s);
    return s;
  }

  // 最多拆分前两个美元符号，剩余文本全部归入本地标识。
  void from_str(const std::string& str) {
    size_t pos = str.find('$');
    // 第一个分隔符之前是租户，允许该段为空。
    if (pos != std::string::npos) {
      tenant = str.substr(0, pos);
      std::string_view sv = str;
      // 用视图扫描剩余部分，确定是否还有命名空间。
      std::string_view ns_id = sv.substr(pos + 1);
      size_t ns_pos = ns_id.find('$');
      // 第二个分隔符存在时才单独取出命名空间。
      if (ns_pos != std::string::npos) {
        ns = std::string(ns_id.substr(0, ns_pos));
        id = std::string(ns_id.substr(ns_pos + 1));
      } else {
        // 两段输入要清掉旧的命名空间。
        ns.clear();
        id = std::string(ns_id);
      }
    } else {
      // 无分隔符时清空原有限定信息，整串作为标识。
      tenant.clear();
      ns.clear();
      id = str;
    }
  }

  // 字符串赋值与构造共用解析规则。
  rgw_user& operator=(const std::string& str) {
    from_str(str);
    return *this;
  }

  // 默认比较按成员声明顺序逐段进行。
  friend auto operator<=>(const rgw_user&, const rgw_user&) = default;

  // 以 user 字段输出当前用户标识。
  void dump(ceph::Formatter *f) const;
  static std::list<rgw_user> generate_test_instances();
};
// 为嵌入角色会话等记录的用户标识提供二进制读写。
WRITE_CLASS_ENCODER(rgw_user)


/// Resources are either owned by accounts, or by users or roles (represented as
/// rgw_user) that don't belong to an account.
///
/// This variant is present in binary encoding formats, so existing types cannot
/// be changed or removed. New types can only be added to the end.
// 变体下标参与持久化，用户在前、账户在后。
using rgw_owner = std::variant<rgw_user, rgw_account_id>;

// 符合账户号格式时优先解释为账户，否则解析用户限定名。
rgw_owner parse_owner(const std::string& str);
// 账户保留原文，用户按限定段拼接。
std::string to_string(const rgw_owner& o);

// 按所有者实际类型选择对应的流输出。
std::ostream& operator<<(std::ostream& out, const rgw_owner& o);

// JSON 使用所有者字符串表示，不额外写变体下标。
void encode_json_impl(const char *name, const rgw_owner& o, ceph::Formatter *f);
// 从 JSON 字符串按账户格式重新判定所有者类型。
void decode_json_obj(rgw_owner& o, JSONObj *obj);
