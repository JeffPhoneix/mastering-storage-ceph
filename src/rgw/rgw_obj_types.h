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

#include <fmt/format.h>

#include "rgw_pool_types.h"
#include "rgw_bucket_types.h"
#include "rgw_user_types.h"

#include "common/dout.h"
#include "common/Formatter.h"

// 桶索引和对象类共用这对字段，定位同名对象的不同实例。
struct rgw_obj_index_key { // cls_rgw_obj_key now aliases this type
  // 索引名已包含命名空间前缀或首下划线转义。
  std::string name;
  // 实例独立存放，索引名中不再拼入版本号。
  std::string instance;

  // 空键可作为尚未指定名称的游标。
  rgw_obj_index_key() {}
  // 仅按索引名构造时实例保持为空。
  rgw_obj_index_key(const std::string &_name) : name(_name) {}
  // 同时保留索引名与实例，用于定位特定版本。
  rgw_obj_index_key(const std::string& n, const std::string& i) : name(n), instance(i) {}

  std::string to_string() const {
    return fmt::format("{}({})", name, instance);
  }

  // 仅有实例而没有名称仍算空键。
  bool empty() const {
    return name.empty();
  }

  // 复用索引键指定新名字时清空旧实例字段。
  void set(const std::string& _name) {
    name = _name;
    instance.clear();
  }

  // 名称和实例都相同才命中同一索引键。
  bool operator==(const rgw_obj_index_key& k) const {
    return (name.compare(k.name) == 0) &&
           (instance.compare(k.instance) == 0);
  }

  // 同名但不同实例也必须区分。
  bool operator!=(const rgw_obj_index_key& k) const {
    return (name.compare(k.name) != 0) ||
           (instance.compare(k.instance) != 0);
  }

  // 索引键先按名称排序，同名条目再比较实例字符串。
  bool operator<(const rgw_obj_index_key& k) const {
    int r = name.compare(k.name);
    // 仅同名时才需要第二级比较。
    if (r == 0) {
      r = instance.compare(k.instance);
    }
    return (r < 0);
  }

  // 反向使用严格次序，让相同实例也满足上界。
  bool operator<=(const rgw_obj_index_key& k) const {
    return !(k < *this);
  }

  // 版本一按名称、实例顺序保存，双方共享同一编码布局。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(1, 1, bl);
    encode(name, bl);
    encode(instance, bl);
    ENCODE_FINISH(bl);
  }
  // 按写入顺序恢复两个独立字段，不在这里拆解命名空间。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START(1, bl);
    decode(name, bl);
    decode(instance, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const {
    f->dump_string("name", name);
    f->dump_string("instance", instance);
  }
  // 从结构化输入恢复索引键，供上层再转换为逻辑键。
  void decode_json(JSONObj *obj);
  static std::list<rgw_obj_index_key> generate_test_instances() {
    std::list<rgw_obj_index_key> ls;
    ls.emplace_back();
    ls.emplace_back();
    ls.back().name = "name";
    ls.back().instance = "instance";
    return ls;
  }

  // 估算单个索引键的编码字节数，包含结构头和两个字符串的长度字段。
  size_t estimate_encoded_size() const {
    constexpr size_t start_overhead = sizeof(__u8) + sizeof(__u8) + sizeof(ceph_le32); // version and length prefix
    constexpr size_t string_overhead = sizeof(__u32); // strings are encoded with 32-bit length prefix
    // 空字符串仍占长度字段，内容按字节计入。
    return start_overhead +
        string_overhead + name.size() +
        string_overhead + instance.size();
  }
};
WRITE_CLASS_ENCODER(rgw_obj_index_key)

// 桶内逻辑键分开保存原名、实例和命名空间，再按目标生成索引名或对象标识。
struct rgw_obj_key {
  // 用户键或内部对象名，尚未添加命名空间转义。
  std::string name;
  // 版本实例可以为空，也可以显式指定特殊值 null。
  std::string instance;
  // 空串表示默认命名空间，内部条带可使用 shadow 等独立空间。
  std::string ns;

  // 默认构造时三个字段都为空。
  rgw_obj_key() {}

  // 单个字符串按原名接收，不解析其中的下划线。
  // cppcheck-suppress noExplicitConstructor
  rgw_obj_key(const std::string& n) : name(n) {}
  // 带实例的普通对象仍位于默认命名空间。
  rgw_obj_key(const std::string& n, const std::string& i) : name(n), instance(i) {}
  // 内部对象可同时指定实例和命名空间。
  rgw_obj_key(const std::string& n, const std::string& i, const std::string& _ns) : name(n), instance(i), ns(_ns) {}

  // 从索引键构造时允许无法拆分的名字按原文保留。
  rgw_obj_key(const rgw_obj_index_key& k) {
    // 索引名只负责还原原名与命名空间。
    parse_index_key(k.name, &name, &ns);
    // 实例以独立索引字段为准。
    instance = k.instance;
  }

  // 拆解索引名，无法识别的单下划线前缀按默认空间的原名处理。
  static void parse_index_key(const std::string& key, std::string *name, std::string *ns) {
    // 没有前导下划线的名字无需反转义。
    if (key[0] != '_') {
      *name = key;
      ns->clear();
      return;
    }
    // 双下划线表示原名自带下划线，只剥去转义的一层。
    if (key[1] == '_') {
      *name = key.substr(1);
      ns->clear();
      return;
    }
    // 单下划线引出命名空间，下一处分隔符之后才是原名。
    ssize_t pos = key.find('_', 1);
    // 缺少结束符时保留整个键，调用者不会收到解析错误。
    if (pos < 0) {
      /* shouldn't happen, just use key */
      *name = key;
      ns->clear();
      return;
    }

    // 只拆第一对分隔符，保留对象名内部的下划线。
    *name = key.substr(pos + 1);
    *ns = key.substr(1, pos -1);
  }

  // 复用键写入普通原名时清除之前的版本和命名空间。
  void set(const std::string& n) {
    name = n;
    instance.clear();
    ns.clear();
  }

  // 按名称与版本重新定位时回到默认命名空间。
  void set(const std::string& n, const std::string& i) {
    name = n;
    instance = i;
    ns.clear();
  }

  // 完整替换三个分量，不再解析名字中的特殊字符。
  void set(const std::string& n, const std::string& i, const std::string& _ns) {
    name = n;
    instance = i;
    ns = _ns;
  }

  // 从索引键赋值时采用可报告失败的对象标识解析路径。
  bool set(const rgw_obj_index_key& index_key) {
    // 缺失命名空间结束符会返回失败，输出字段可能已部分改变。
    if (!parse_raw_oid(index_key.name, this)) {
      return false;
    }
    // 解析成功后独立实例字段覆盖从名字里拆出的值。
    instance = index_key.instance;
    return true;
  }

  // 只替换版本，保留清单已生成的条带名和命名空间。
  void set_instance(const std::string& i) {
    instance = i;
  }

  // 返回键内保存的实例原值，包括显式的 null。
  const std::string& get_instance() const {
    return instance;
  }

  // 切换命名空间时保留原名和实例。
  void set_ns(const std::string& _ns) {
    ns = _ns;
  }

  // 供列举等路径判断对象是否属于请求的空间。
  const std::string& get_ns() const {
    return ns;
  }

  // 生成桶索引中的名称部分，实例另存为索引字段。
  std::string get_index_key_name() const {
    // 默认空间不添加命名空间标签。
    if (ns.empty()) {
      // 空名或普通首字符允许直接复用原名。
      if (name.size() < 1 || name[0] != '_') {
        return name;
      }
      // 多加一个下划线，避免用户键被误解成内部对象。
      return std::string("_") + name;
    };

    // 非默认空间用两侧下划线把空间名与原名分开。
    return fmt::format("_{}_{}", ns, name);
  };

  // 索引更新用这两个字段构造条目，分片选择另取哈希输入，生成键时尚未提交索引。
  void get_index_key(rgw_obj_index_key* key) const {
    // 先按索引格式转义名称。
    key->name = get_index_key_name();
    // 即使底层对象名省略 null，索引字段仍保留原实例值。
    key->instance = instance;
  }

  // 为旧对象恢复参与存储定位的原名，兼容首下划线转义。
  std::string get_loc() const {
    /*
     * For backward compatibility. Older versions used to have object locator on all objects,
     * however, the name was the effective object locator. This had the same effect as not
     * having object locator at all for most objects but the ones that started with underscore as
     * these were escaped.
     */
    // 默认空间的转义名与旧定位键不同，须显式返回未转义原名。
    if (name[0] == '_' && ns.empty()) {
      return name;
    }

    // 其他对象不需要额外的定位键。
    return {};
  }

  // 命名空间和版本本身不能构成非空对象名。
  bool empty() const {
    return name.empty();
  }

  // 显式 null 指代空版本，与未指定实例的空串可区分。
  bool have_null_instance() const {
    return instance == "null";
  }

  // 这里只检查是否指定了实例，因此 null 也算已指定。
  bool have_instance() const {
    return !instance.empty();
  }

  // 只有非空且非 null 的版本才进入底层对象名。
  bool need_to_encode_instance() const {
    return have_instance() && !have_null_instance();
  }

  // 生成尚未添加桶标记的对象标识，将需要编码的实例嵌入前缀。
  std::string get_oid() const {
    // 默认空间且无需版本前缀时沿用普通对象命名。
    if (ns.empty() && !need_to_encode_instance()) {
      // 普通名字可直接返回，空名也不添加转义。
      if (name.size() < 1 || name[0] != '_') {
        return name;
      }
      // 对首下划线加一层转义，便于读取时还原。
      return std::string("_") + name;
    }

    // 前缀从命名空间开始，只有版本时空间部分可以为空。
    std::string oid = "_";
    oid.append(ns);
    // 真实版本号用冒号与空间名分隔。
    if (need_to_encode_instance()) {
      oid.append(std::string(":") + instance);
    }
    // 结束前缀后原样拼入名称，后续下划线属于名字本身。
    oid.append("_");
    oid.append(name);
    return oid;
  }

  // 此处相等只比较原名和实例，命名空间不同也可能相等。
  bool operator==(const rgw_obj_key& k) const {
    return (name.compare(k.name) == 0) &&
           (instance.compare(k.instance) == 0);
  }

  // 逻辑键的排序同样忽略命名空间，与完整对象的排序规则有别。
  bool operator<(const rgw_obj_key& k) const {
    int r = name.compare(k.name);
    // 同名时按实例的字典序排列，不推断版本时间。
    if (r == 0) {
      r = instance.compare(k.instance);
    }
    return (r < 0);
  }

  // 用相同的排序规则判断是否未超过给定键。
  bool operator<=(const rgw_obj_key& k) const {
    return !(k < *this);
  }

  // 原地拆解对象标识前缀中的命名空间及可选实例。
  static void parse_ns_field(std::string& ns, std::string& instance) {
    int pos = ns.find(':');
    // 有冒号时先保留右侧实例，再截短左侧空间名。
    if (pos >= 0) {
      instance = ns.substr(pos + 1);
      ns = ns.substr(0, pos);
    } else {
      // 没有实例分隔符时清掉调用者可能留下的旧值。
      instance.clear();
    }
  }

  // 将桶内对象标识还原为逻辑键，结构残缺时返回失败。
  // takes an oid and parses out the namespace (ns), name, and
  // instance
  static bool parse_raw_oid(const std::string& oid, rgw_obj_key *key) {
    // 先清空可选字段，失败时不会回滚原键。
    key->instance.clear();
    key->ns.clear();
    // 普通名字不带前缀，直接作为默认空间的原名。
    if (oid[0] != '_') {
      key->name = oid;
      return true;
    }

    // 双下划线优先解释为转义，后面的内容不再拆分。
    if (oid.size() >= 2 && oid[1] == '_') {
      key->name = oid.substr(1);
      return true;
    }

    // 带空间的最短前缀也要有两个分隔符和一个内容字节。
    if (oid.size() < 3) // for namespace, min size would be 3: _x_
      return false;

    // 跳过起始符和首个内容字节，再找前缀结尾。
    size_t pos = oid.find('_', 2); // oid must match ^_[^_].+$
    // 找不到结束符就无法区分命名空间和原名。
    if (pos == std::string::npos)
      return false;

    // 暂存完整前缀内容，可能同时包含版本。
    key->ns = oid.substr(1, pos - 1);
    // 将冒号后的版本移到独立字段。
    parse_ns_field(key->ns, key->instance);

    // 分隔符之后全部归入原名。
    key->name = oid.substr(pos + 1);
    return true;
  }

  /**
   * Translate a namespace-mangled object name to the user-facing name
   * existing in the given namespace.
   *
   * If the object is part of the given namespace, it returns true
   * and cuts down the name to the unmangled version. If it is not
   * part of the given namespace, it returns false.
   */
  // 解析成功且命名空间相符才接收对象，失败并不保证输出未改动。
  static bool oid_to_key_in_ns(const std::string& oid, rgw_obj_key *key, const std::string& ns) {
    // 先反转义原名并提取版本与命名空间。
    bool ret = parse_raw_oid(oid, key);
    // 格式错误时无需再匹配目标空间。
    if (!ret) {
      return ret;
    }

    // 格式合法但属于其他空间也会被过滤。
    return (ns == key->ns);
  }

  /**
   * Given a mangled object name and an empty namespace std::string, this
   * function extracts the namespace into the std::string and sets the object
   * name to be the unmangled version.
   *
   * It returns true after successfully doing so, or
   * false if it fails.
   */
  // 原地剥离命名空间并额外拒绝前缀中含点号的名字。
  static bool strip_namespace_from_name(std::string& name, std::string& ns, std::string& instance) {
    // 先清除旧空间和实例，普通名可直接沿用。
    ns.clear();
    instance.clear();
    // 没有编码前缀时原名保持不变。
    if (name[0] != '_') {
      return true;
    }

    // 从起始下划线后寻找空间结束位置。
    size_t pos = name.find('_', 1);
    // 找不到第二个下划线时保留输入名并报告失败。
    if (pos == std::string::npos) {
      return false;
    }

    // 首两个字符都是下划线时只需解除转义。
    if (name[1] == '_') {
      name = name.substr(1);
      return true;
    }

    // 检查第一个点号是否落在前缀内，原名中的点号不受限制。
    size_t period_pos = name.find('.');
    if (period_pos < pos) {
      // 前缀内含点号时拒绝拆分，不截断输入名。
      return false;
    }

    // 先取出前缀再缩短原字符串，避免丢失实例信息。
    ns = name.substr(1, pos-1);
    name = name.substr(pos+1, std::string::npos);

    // 从剥下的前缀继续分离版本。
    parse_ns_field(ns, instance);
    return true;
  }

  // 版本二在原名和实例之后追加命名空间，保留版本一字段顺序。
  void encode(bufferlist& bl) const {
    ENCODE_START(2, 1, bl);
    encode(name, bl);
    encode(instance, bl);
    encode(ns, bl);
    ENCODE_FINISH(bl);
  }
  // 解码旧键时只消费该版本实际写入的字段。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(name, bl);
    decode(instance, bl);
    // 版本一没有命名空间，此分支跳过时不会改写现有空间值。
    if (struct_v >= 2) {
      decode(ns, bl);
    }
    DECODE_FINISH(bl);
  }
  void dump(Formatter *f) const;
  // 从独立的名称、实例和命名空间字段恢复逻辑键。
  void decode_json(JSONObj *obj);
};
WRITE_CLASS_ENCODER(rgw_obj_key)

#if FMT_VERSION >= 90000
template<> struct fmt::formatter<rgw_obj_key> : fmt::formatter<std::string_view> {
  template <typename FormatContext>
  auto format(const rgw_obj_key& key, FormatContext& ctx) const {
    if (key.instance.empty()) {
      return formatter<std::string_view>::format(key.name, ctx);
    } else {
      return fmt::format_to(ctx.out(), "{}[{}]", key.name, key.instance);
    }
  }
};
#endif

inline std::ostream& operator<<(std::ostream& out, const rgw_obj_key &key) {
#if FMT_VERSION >= 90000
  return out << fmt::format("{}", key);
#else
  if (key.instance.empty()) {
    return out << fmt::format("{}", key.name);
  } else {
    return out << fmt::format("{}[{}]", key.name, key.instance);
  }
#endif
}

// 已解析到底层存储的对象地址，访问时还需保留定位键。
struct rgw_raw_obj {
  // 目标池及其池命名空间决定存储上下文。
  rgw_pool pool;
  // 池内对象标识，可包含桶标记和编码后的键。
  std::string oid;
  // 可选定位键影响对象放置，不能由显示名称一概推断。
  std::string loc;

  // 默认地址尚未选定底层对象。
  rgw_raw_obj() {}
  // 只给出池和对象名时定位键为空。
  rgw_raw_obj(const rgw_pool& _pool, const std::string& _oid) {
    init(_pool, _oid);
  }
  // 显式定位键在初始化池和对象名之前保存。
  rgw_raw_obj(const rgw_pool& _pool, const std::string& _oid, const std::string& _loc) : loc(_loc) {
    init(_pool, _oid);
  }

  // 复用地址时只改池和对象标识，已有定位键保留。
  void init(const rgw_pool& _pool, const std::string& _oid) {
    pool = _pool;
    oid = _oid;
  }

  // 以对象标识为空判断是否缺少目标，即使已指定池。
  bool empty() const {
    return oid.empty();
  }

  // 从版本六起直接保存池、对象标识和定位键。
  void encode(bufferlist& bl) const {
    ENCODE_START(6, 6, bl);
    encode(pool, bl);
    encode(oid, bl);
    encode(loc, bl);
    ENCODE_FINISH(bl);
  }

  // 旧格式先还原逻辑对象，再由桶和键推导底层地址。
  void decode_from_rgw_obj(bufferlist::const_iterator& bl);

  // 探测版本后选择独立地址布局或旧逻辑对象布局。
  void decode(bufferlist::const_iterator& bl) {
    // 保存读头前的字节位置，旧解码器需要从结构开头重读。
    unsigned ofs = bl.get_off();
    DECODE_START(6, bl);
    // 早于版本六的数据仍按旧对象结构解释。
    if (struct_v < 6) {
      /*
       * this object was encoded as rgw_obj, prior to rgw_raw_obj been split out of it,
       * let's decode it as rgw_obj and convert it
       */
      // 回退已消费的版本头，防止旧解码器错位。
      bl.seek(ofs);
      // 转换函数负责消费整个旧结构，返回后无需再读新字段。
      decode_from_rgw_obj(bl);
      return;
    }
    // 新格式直接恢复访问地址的三个分量。
    decode(pool, bl);
    decode(oid, bl);
    decode(loc, bl);
    DECODE_FINISH(bl);
  }

  // 底层地址按池、对象标识、定位键逐级排序。
  bool operator<(const rgw_raw_obj& o) const {
    int r = pool.compare(o.pool);
    // 只有同池地址才需要比较对象标识。
    if (r == 0) {
      r = oid.compare(o.oid);
      // 同池同名时仍按定位键区分。
      if (r == 0) {
        r = loc.compare(o.loc);
      }
    }
    return (r < 0);
  }

  // 三个地址分量全部一致才视为相同底层对象。
  bool operator==(const rgw_raw_obj& o) const {
    return (pool == o.pool && oid == o.oid && loc == o.loc);
  }

  void dump(Formatter *f) const;
  static std::list<rgw_raw_obj> generate_test_instances();
  // 从结构化输入读取池、对象标识和定位键。
  void decode_json(JSONObj *obj);

  inline std::string to_str() const {
    return pool.to_str() + ":" + oid;
  }
};
WRITE_CLASS_ENCODER(rgw_raw_obj)

inline std::ostream& operator<<(std::ostream& out, const rgw_raw_obj& o) {
  out << o.pool << ":" << o.oid;
  return out;
}

// 将桶与逻辑键绑定，另携带选池和选择索引分片所需的上下文。
struct rgw_obj {
  // 桶实例提供对象归属和显式放置配置。
  rgw_bucket bucket;
  // 逻辑键保留原名、命名空间和版本，按需派生不同标识。
  rgw_obj_key key;

  // 额外数据标志只在内存中参与选池，解码时不能靠对象编码恢复。
  bool in_extra_data{false}; /* in-memory only member, does not serialize */

  // Represents the hash index source for this object once it is set (non-empty)
  // 非空时替代原名参与分片哈希，例如上传分段沿用目标对象名。
  std::string index_hash_source;

  // 默认构造可供清单随后填充目标桶与键。
  rgw_obj() {}
  // 普通名称构造默认空间中未指定实例的对象。
  rgw_obj(const rgw_bucket& b, const std::string& name) : bucket(b), key(name) {}
  // 从完整逻辑键保留命名空间和版本。
  rgw_obj(const rgw_bucket& b, const rgw_obj_key& k) : bucket(b), key(k) {}
  // 从桶索引条目还原逻辑键再绑定所属桶。
  rgw_obj(const rgw_bucket& b, const rgw_obj_index_key& k) : bucket(b), key(k) {}

  // 替换桶与完整键，复用时不重置额外数据标志和分片哈希来源。
  void init(const rgw_bucket& b, const rgw_obj_key& k) {
    bucket = b;
    key = k;
  }

  // 仅指定新名称时通过键的重设接口清除旧实例和空间。
  void init(const rgw_bucket& b, const std::string& name) {
    bucket = b;
    key.set(name);
  }

  // 按桶、原名、实例及空间完整指定逻辑对象。
  void init(const rgw_bucket& b, const std::string& name, const std::string& i, const std::string& n) {
    bucket = b;
    key.set(name, i, n);
  }

  // 初始化指定空间的无版本对象，显式清除复用时残留的实例。
  void init_ns(const rgw_bucket& b, const std::string& name, const std::string& n) {
    bucket = b;
    key.name = name;
    key.instance.clear();
    key.ns = n;
  }

  // 是否有对象由键名决定，只有桶信息仍为空。
  bool empty() const {
    return key.empty();
  }

  // 保留桶与分片选择信息，仅替换逻辑键。
  void set_key(const rgw_obj_key& k) {
    key = k;
  }

  // 将版本及空间编码交给键，桶标记由后续地址转换添加。
  std::string get_oid() const {
    return key.get_oid();
  }

  // 返回选择桶索引分片的哈希输入，覆盖值不会改写索引条目名。
  const std::string& get_hash_object() const {
    return index_hash_source.empty() ? key.name : index_hash_source;
  }

  // 标记本次访问是否需要额外数据池。
  void set_in_extra_data(bool val) {
    in_extra_data = val;
  }

  // 供放置路径查询内存标志，实际选池还取决于桶配置。
  bool is_in_extra_data() const {
    return in_extra_data;
  }

  // 版本六按桶、空间、原名和实例写入，不保存选池标志及分片哈希来源。
  void encode(bufferlist& bl) const {
    ENCODE_START(6, 6, bl);
    encode(bucket, bl);
    encode(key.ns, bl);
    encode(key.name, bl);
    encode(key.instance, bl);
//    encode(placement_id, bl);
    ENCODE_FINISH(bl);
  }

  // 根据历史版本恢复逻辑键，兼容旧布局中已拼入前缀的名字。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START_LEGACY_COMPAT_LEN(6, 3, 3, bl);
    // 旧对象先存桶名和定位键，再存命名空间及编码名称。
    if (struct_v < 6) {
      std::string s;
      decode(bucket.name, bl); /* bucket.name */
      // 消费旧定位键以保持后续字段对齐，当前对象不保存该值。
      decode(s, bl); /* loc */
      decode(key.ns, bl);
      decode(key.name, bl);
      // 版本二起可用完整桶记录补充先前读到的桶名。
      if (struct_v >= 2)
        decode(bucket, bl);
      // 版本四起才有独立实例字段。
      if (struct_v >= 4)
        decode(key.instance, bl);
      // 无命名空间和版本时只需处理普通名的转义。
      if (key.ns.empty() && key.instance.empty()) {
        // 去掉旧编码为首下划线添加的一层转义。
        if (key.name[0] == '_') {
          key.name = key.name.substr(1);
        }
      } else {
        // 版本五另存原名，可直接覆盖先读到的编码名。
        if (struct_v >= 5) {
          decode(key.name, bl);
        } else {
          // 更早的记录只能从编码名中寻找前缀结束符。
          ssize_t pos = key.name.find('_', 1);
          // 缺少分隔符时抛出格式异常，避免把残缺名字当成有效键。
          if (pos < 0) {
            throw buffer::malformed_input();
          }
          // 保留分隔符后的完整原名。
          key.name = key.name.substr(pos + 1);
        }
      }
    } else {
      // 新格式各分量独立保存，无需再剥离前缀或转义。
      decode(bucket, bl);
      decode(key.ns, bl);
      decode(key.name, bl);
      decode(key.instance, bl);
//      decode(placement_id, bl);
    }
    DECODE_FINISH(bl);
  }
  void dump(Formatter *f) const;
  static std::list<rgw_obj> generate_test_instances();

  // 相等判断复用逻辑键和桶的比较，键比较未纳入命名空间。
  bool operator==(const rgw_obj& o) const {
    return (key == o.key) &&
           (bucket == o.bucket);
  }
  // 有序容器按原名、桶标识、命名空间和实例逐层区分对象。
  bool operator<(const rgw_obj& o) const {
    int r = key.name.compare(o.key.name);
    // 原名相同时先区分所属桶实例。
    if (r == 0) {
      r = bucket.bucket_id.compare(o.bucket.bucket_id); /* not comparing bucket.name, if bucket_id is equal so will be bucket.name */
      // 同桶同名仍可属于不同内部空间，此处与相等判断的字段不同。
      if (r == 0) {
        r = key.ns.compare(o.key.ns);
        // 最后用实例区分同空间下的不同版本。
        if (r == 0) {
          r = key.instance.compare(o.key.instance);
        }
      }
    }

    return (r < 0);
  }

  // 从桶的显式放置配置中选取数据池，未配置额外池时回退。
  const rgw_pool& get_explicit_data_pool() {
    // 普通访问以及缺少额外池的访问都使用常规数据池。
    if (!in_extra_data || bucket.explicit_placement.data_extra_pool.empty()) {
      return bucket.explicit_placement.data_pool;
    }
    // 只有标记为额外数据且配置了相应池才走此分支。
    return bucket.explicit_placement.data_extra_pool;
  }
};
WRITE_CLASS_ENCODER(rgw_obj)
