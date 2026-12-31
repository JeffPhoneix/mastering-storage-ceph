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
 * introduce changes or include files which can only be compiled in
 * radosgw or OSD contexts (e.g., rgw_sal.h, rgw_common.h)
 */

#pragma once

#include <string>
#include <fmt/format.h>

#include "include/encoding.h"
#include "include/types.h"
#include "common/Formatter.h"

class JSONObj;

// 用池名和命名空间共同定位 RADOS 存储位置，供桶布局和原始对象复用。
struct rgw_pool {
  // 池名为空时布局选择逻辑视为未指定池。
  std::string name;
  // 同一池可按命名空间隔离对象，空串表示默认命名空间。
  std::string ns;

  // 默认构造得到未指定的池位置。
  rgw_pool() = default;
  // 复制位置时保留命名空间，避免同名池内的对象改换位置。
  rgw_pool(const rgw_pool& _p) : name(_p.name), ns(_p.ns) {}
  // 移动时一并转移两个字符串。
  rgw_pool(rgw_pool&&) = default;
  // 单串构造接受带转义的池描述。
  rgw_pool(const std::string& _s) {
    // 由统一解析器区分分隔冒号与名称中的字面冒号。
    from_str(_s);
  }
  // 已拆分的两个名称直接保存，无需再次反转义。
  rgw_pool(const std::string& _name, const std::string& _ns) : name(_name), ns(_ns) {}

  // 输出时转义名称中的特殊字符，空命名空间省略冒号后缀。
  std::string to_str() const;
  // 按未转义的冒号切分，只有取得后半段时才重新填写命名空间。
  void from_str(const std::string& s);

  // 允许已有实例从池描述重新初始化。
  void init(const std::string& _s) {
    // 沿用单串构造的解析规则，调用前没有另行清空命名空间。
    from_str(_s);
  }

  // 判断布局是否显式指定了池，单独设置命名空间仍算空。
  bool empty() const {
    return name.empty();
  }

  // 返回字典序比较结果，零表示两个位置完全相同。
  int compare(const rgw_pool& p) const {
    // 先按池名决定顺序。
    int r = name.compare(p.name);
    // 池名不同就无需比较各自池内的命名空间。
    if (r != 0) {
      return r;
    }
    // 同名池还要区分命名空间。
    return ns.compare(p.ns);
  }

  // 将池位置追加到外层结构的二进制缓冲区。
  void encode(ceph::buffer::list& bl) const {
     // 当前格式和最低兼容版本均为十，与旧桶结构的版本区分开。
     ENCODE_START(10, 10, bl);
    // 先写池名，保持首字段与旧格式的读取顺序一致。
    encode(name, bl);
    // 命名空间单独编码，无需使用文本格式的转义规则。
    encode(ns, bl);
    // 回填本段长度，供解码器定位下一字段。
    ENCODE_FINISH(bl);
  }

  // 声明从桶编码提取池位置的专用入口，常规版本分支见下方解码函数。
  void decode_from_bucket(ceph::buffer::list::const_iterator& bl);

  // 从当前迭代位置读取池，同时兼容此处曾存放的旧桶记录。
  void decode(ceph::buffer::list::const_iterator& bl) {
    // 从第三版起读取兼容版本和长度，更早的记录没有这两项。
    DECODE_START_LEGACY_COMPAT_LEN(10, 3, 3, bl);

    // 两种布局都用首个字符串填充池名。
    decode(name, bl);

    // 旧桶的后续字段不能当成命名空间，复用实例时此分支也不会清空原值。
    if (struct_v < 10) {

    /*
     * note that rgw_pool can be used where rgw_bucket was used before
     * therefore we inherit rgw_bucket's old versions. However, we only
     * need the first field from rgw_bucket. unless we add more fields
     * in which case we'll need to look at struct_v, and check the actual
     * version. Anything older than 10 needs to be treated as old rgw_bucket
     */

    } else {
      // 第十版起按独立池结构继续读取命名空间。
      decode(ns, bl);
    }

    // 有长度边界时检查是否越界，并跳过本段尚未消费的尾部。
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_string("name", name);
    f->dump_string("ns", ns);
  }

  static std::list<rgw_pool> generate_test_instances() {
    std::list<rgw_pool> o;
    o.emplace_back();
    o.push_back(rgw_pool("pool", "ns"));
    return o;
  }

  // 用另一位置的池名和命名空间一起覆盖当前值。
  rgw_pool& operator=(const rgw_pool&) = default;

  // 相等判断与布局比较共用同一套字段规则。
  bool operator==(const rgw_pool& p) const {
    return (compare(p) == 0);
  }
  // 任一位置分量不同就判为不等。
  bool operator!=(const rgw_pool& p) const {
    return !(*this == p);
  }
  // 为有序容器提供与 compare 一致的严格顺序。
  bool operator<(const rgw_pool& p) const {
    int r = name.compare(p.name);
    // 仅在池名相同时让命名空间决定先后。
    if (r == 0) {
      return (ns.compare(p.ns) < 0);
    }
    // 不同池直接采用池名顺序。
    return (r < 0);
  }
};
// 让外层结构可通过通用编码接口读写池位置。
WRITE_CLASS_ENCODER(rgw_pool)

inline std::ostream& operator<<(std::ostream& out, const rgw_pool& p) {
  out << p.to_str();
  return out;
}

// 桶的显式布局分别指定普通数据、额外数据和桶索引的位置。
struct rgw_data_placement_target {
  // 选取对象头所在池时，非空的数据池启用显式布局。
  rgw_pool data_pool;
  // 标记为 in_extra_data 的对象优先使用这个位置。
  rgw_pool data_extra_pool;
  // 桶索引使用独立位置，不参与额外数据池的回退。
  rgw_pool index_pool;

  // 默认布局的三个池都未指定。
  rgw_data_placement_target() = default;
  // 复制布局时保留额外数据池是否显式设置的区别。
  rgw_data_placement_target(const rgw_data_placement_target&) = default;
  // 移动整个布局时一并转移三处池位置。
  rgw_data_placement_target(rgw_data_placement_target&&) = default;

  // 按数据、额外数据、索引的顺序保存原始配置，暂不展开回退值。
  rgw_data_placement_target(const rgw_pool& data_pool,
                            const rgw_pool& data_extra_pool,
                            const rgw_pool& index_pool)
    : data_pool(data_pool),
      data_extra_pool(data_extra_pool),
      index_pool(index_pool) {
  }

  // 赋值时完整替换三项配置。
  rgw_data_placement_target&
  operator=(const rgw_data_placement_target&) = default;

  // 返回当前布局内的池引用，调用方需保证布局仍然有效。
  const rgw_pool& get_data_extra_pool() const {
    // 额外数据池没有池名时与普通数据共用位置。
    if (data_extra_pool.empty()) {
      return data_pool;
    }
    // 显式配置优先，连同该池自己的命名空间返回。
    return data_extra_pool;
  }

  // 按三个原始位置依次比较，首个差异决定结果。
  int compare(const rgw_data_placement_target& t) {
    int c = data_pool.compare(t.data_pool);
    // 普通数据池不同即可区分布局。
    if (c != 0) {
      return c;
    }
    // 显式指定相同数据池与留空回退可能落到同一位置，但配置仍有区别。
    c = data_extra_pool.compare(t.data_extra_pool);
    // 额外数据池不同就不再检查索引位置。
    if (c != 0) {
      return c;
    }
    // 两类数据位置相同后，索引池决定是否完全相等。
    return index_pool.compare(t.index_pool);
  };

  void dump(ceph::Formatter *f) const;
  // 从 JSON 的三个池字段恢复布局，读取时保留独立的额外数据配置。
  void decode_json(JSONObj *obj);
};
