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
#include "rgw_user_types.h"
#include "rgw_placement_types.h"

#include "common/dout.h"
#include "common/Formatter.h"

struct cls_user_bucket;

// 轻量桶键只描述身份，查找时无需携带数据池和索引池。
struct rgw_bucket_key {
  // 空租户对应旧的全局命名空间。
  std::string tenant;
  // 桶名在租户范围内解释。
  std::string name;
  // 同名桶可有不同实例，空串表示键未限定实例。
  std::string bucket_id;

  // 已知实例时保留三项，供精确定位。
  rgw_bucket_key(const std::string& _tenant,
                 const std::string& _name,
                 const std::string& _bucket_id) : tenant(_tenant),
                                                  name(_name),
                                                  bucket_id(_bucket_id) {}
  // 只有租户和名字时构造不限定实例的键。
  rgw_bucket_key(const std::string& _tenant,
                 const std::string& _name) : tenant(_tenant),
                                             name(_name) {}
};

// 桶描述把可比较的身份与存储定位信息放在一起。
struct rgw_bucket {
  // 租户参与排序和哈希，防止跨租户同名桶混淆。
  std::string tenant;
  // 保存不含租户前缀的桶名。
  std::string name;
  // 用于构造底层对象名前缀，与列表翻页游标用途不同。
  std::string marker;
  // 实例标识用于区分同名桶的不同实例。
  std::string bucket_id;
  // 显式指定数据池、额外数据池和索引池，编码时以数据池是否为空为准。
  rgw_data_placement_target explicit_placement;

  // 默认构造留给解码或分步填充。
  rgw_bucket() { }
  // 用户桶条目不带租户，从用户身份补齐。
  // cppcheck-suppress noExplicitConstructor
  explicit rgw_bucket(const rgw_user& u, const cls_user_bucket& b);

  // 按指定实例构造身份，存储位置仍待补充。
  rgw_bucket(const std::string& _tenant,
	     const std::string& _name,
	     const std::string& _bucket_id) : tenant(_tenant),
                                              name(_name),
                                              bucket_id(_bucket_id) {}
  // 按名称寻址时允许调用方稍后解析当前实例。
  rgw_bucket(const std::string& _tenant,
	     const std::string& _name)
      : tenant(_tenant), name(_name) {}
  // 从轻量键复制身份，不推导对象前缀或池名。
  rgw_bucket(const rgw_bucket_key& bk) : tenant(bk.tenant),
                                         name(bk.name),
                                         bucket_id(bk.bucket_id) {}
  // 复制桶描述时连同显式放置一起保留。
  rgw_bucket(const rgw_bucket&) = default;
  // 临时桶描述可直接移交字符串和池信息。
  rgw_bucket(rgw_bucket&&) = default;

  // 匹配查询允许任一侧省略实例，不能用作哈希表的相等关系。
  bool match(const rgw_bucket& b) const {
    return (tenant == b.tenant &&
	    name == b.name &&
	    // 只有双方都指定实例且标识不同时，实例这一项才拒绝匹配。
	    (bucket_id == b.bucket_id ||
	     bucket_id.empty() ||
	     b.bucket_id.empty()));
  }

  // 写入用户桶条目时把池转成字符串，租户由外层用户提供。
  void convert(cls_user_bucket *b) const;

  // 按版本十的字段顺序写出桶身份，池信息放在可选尾部。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(10, 10, bl);
    encode(name, bl);
    encode(marker, bl);
    encode(bucket_id, bl);
    encode(tenant, bl);
    // 仅设置索引池不会触发显式放置编码。
    bool encode_explicit = !explicit_placement.data_pool.empty();
    encode(encode_explicit, bl);
    // 存在显式放置时三个池成组写出，空的额外池也占一个字段。
    if (encode_explicit) {
      encode(explicit_placement.data_pool, bl);
      encode(explicit_placement.data_extra_pool, bl);
      encode(explicit_placement.index_pool, bl);
    }
    ENCODE_FINISH(bl);
  }

  // 按记录版本恢复桶描述，旧格式的池名分散在身份字段之间。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START_LEGACY_COMPAT_LEN(10, 3, 3, bl);
    decode(name, bl);
    // 版本十以前紧跟桶名的是数据池名。
    if (struct_v < 10) {
      decode(explicit_placement.data_pool.name, bl);
    }
    // 版本一没有对象前缀和实例号。
    if (struct_v >= 2) {
      decode(marker, bl);
      // 版本二、三存的是无符号整数，读出后转为十进制文本。
      if (struct_v <= 3) {
        uint64_t id;
        decode(id, bl);
        char buf[16];
        snprintf(buf, sizeof(buf), "%" PRIu64, id);
        bucket_id = buf;
      } else {
        // 从版本四开始直接读取字符串实例标识。
        decode(bucket_id, bl);
      }
    }
    // 新格式在租户之后统一读取池，不能在这里提前消耗。
    if (struct_v < 10) {
      // 版本五起可把索引单独放入另一个池。
      if (struct_v >= 5) {
        decode(explicit_placement.index_pool.name, bl);
      } else {
        // 旧记录缺少独立索引池，沿用数据池。
        explicit_placement.index_pool = explicit_placement.data_pool;
      }
      // 版本七起额外数据池才有独立字段。
      if (struct_v >= 7) {
        decode(explicit_placement.data_extra_pool.name, bl);
      }
    }
    // 租户从版本八开始随桶身份保存。
    if (struct_v >= 8) {
      decode(tenant, bl);
    }
    // 版本十起以流中的存在位决定是否读取完整池描述。
    if (struct_v >= 10) {
      bool decode_explicit = !explicit_placement.data_pool.empty();
      decode(decode_explicit, bl);
      // 标志为假时跳过整组字段，不主动清空复用对象的池。
      if (decode_explicit) {
        decode(explicit_placement.data_pool, bl);
        decode(explicit_placement.data_extra_pool, bl);
        decode(explicit_placement.index_pool, bl);
      }
    }
    DECODE_FINISH(bl);
  }

  // 按租户生成入口名，不包含实例号。
  std::string get_namespaced_name() const {
    // 全局桶沿用原名，不添加前导斜杠。
    if (tenant.empty()) {
      return name;
    }
    return tenant + std::string("/") + name;
  }

  // 只替换实例号，保留已有对象前缀和放置。
  void update_bucket_id(const std::string& new_bucket_id) {
    bucket_id = new_bucket_id;
  }

  // 默认键形如租户/桶名:实例，预留容量供调用方追加后缀。
  // format a key for the bucket/instance. pass delim=0 to skip a field
  std::string get_key(char tenant_delim = '/',
                      char id_delim = ':',
                      size_t reserve = 0) const;

  // 没有单独配置额外池时返回显式数据池的引用。
  const rgw_pool& get_data_extra_pool() const {
    return explicit_placement.get_data_extra_pool();
  }

  void dump(ceph::Formatter *f) const;
  // 从 JSON 恢复放置时也接受旧版平铺的池名字段。
  void decode_json(JSONObj *obj);
  static std::list<rgw_bucket> generate_test_instances();

  // 赋值覆盖整个桶描述，包括不参与身份比较的字段。
  rgw_bucket& operator=(const rgw_bucket&) = default;

  // 依次按租户、桶名和实例号排序，放置调整不改变键的位置。
  bool operator<(const rgw_bucket& b) const {
    if (tenant != b.tenant) {
      return tenant < b.tenant;
    } else if (name != b.name) {
      return name < b.name;
    } else {
      return bucket_id < b.bucket_id;
    }
  }

  // 反向比较沿用相同的三层优先级。
  bool operator>(const rgw_bucket& b) const {
    if (tenant != b.tenant) {
      return tenant > b.tenant;
    } else if (name != b.name) {
      return name > b.name;
    } else {
      return bucket_id > b.bucket_id;
    }
  }

  // 精确相等要求实例号也一致，空实例在这里没有通配含义。
  bool operator==(const rgw_bucket& b) const {
    return (tenant == b.tenant) && (name == b.name) && \
           (bucket_id == b.bucket_id);
  }
  // 任一身份字段不同就视为不同桶键。
  bool operator!=(const rgw_bucket& b) const {
    return (tenant != b.tenant) || (name != b.name) ||
           (bucket_id != b.bucket_id);
  }
};
WRITE_CLASS_ENCODER(rgw_bucket)

namespace std {
// 哈希只混合精确相等所比较的三项，忽略对象前缀与池。
template<>
struct hash<rgw_bucket>
{
  std::size_t operator ()(const rgw_bucket& b) const noexcept {
    return ((std::hash<decltype(b.tenant)>{}(b.tenant) << 2) ^
	    (std::hash<decltype(b.name)>{}(b.name) << 1) ^
	    std::hash<decltype(b.bucket_id)>{}(b.bucket_id));
  }
};
}

inline std::ostream& operator<<(std::ostream& out, const rgw_bucket &b) {
  out << b.tenant << ":" << b.name << "[" << b.bucket_id << "])";
  return out;
}

// 把放置规则与桶描述配对，供对象布局引用。
struct rgw_bucket_placement {
  // 规则携带放置目标与存储类别。
  rgw_placement_rule placement_rule;
  // 桶本身还能提供显式池位置。
  rgw_bucket bucket;

  void dump(Formatter *f) const;
}; /* rgw_bucket_placement */

// 用桶身份和分片号共同定位一个桶索引分片。
struct rgw_bucket_shard {
  // 保留所属桶实例，避免不同桶的同号分片混用。
  rgw_bucket bucket;
  // 负值表示未指定分片，零是有效编号。
  int shard_id;

  // 默认构造时不选定任何分片。
  rgw_bucket_shard() : shard_id(-1) {}
  // 从已解析的桶和分片号建立联合键。
  rgw_bucket_shard(const rgw_bucket& _b, int _sid) : bucket(_b), shard_id(_sid) {}

  // 仅在编号非负且启用分隔符时追加十进制分片后缀。
  std::string get_key(char tenant_delim = '/', char id_delim = ':',
                      char shard_delim = ':',
                      size_t reserve = 0) const;

  // 先按桶身份分组，只有同一桶内才比较编号。
  bool operator<(const rgw_bucket_shard& b) const {
    if (bucket < b.bucket) {
      return true;
    }
    if (b.bucket < bucket) {
      return false;
    }
    return shard_id < b.shard_id;
  }

  // 同名不同实例或同实例不同分片都不能视为同一个键。
  bool operator==(const rgw_bucket_shard& b) const {
    return (bucket == b.bucket &&
            shard_id == b.shard_id);
  }
}; /* rgw_bucket_shard */

namespace std {
// 把分片号混入桶哈希，使同一桶内的分片可独立查找。
template<>
struct hash<rgw_bucket_shard>
{
  std::size_t operator ()(const rgw_bucket_shard& bs) const noexcept {
    return ((std::hash<decltype(bs.bucket)>{}(bs.bucket) << 1) ^
	    std::hash<decltype(bs.shard_id)>{}(bs.shard_id));
  }
};
}

// 二进制键先写完整桶描述，再写有符号分片号。
void encode(const rgw_bucket_shard& b, bufferlist& bl, uint64_t f=0);
// 按写入顺序读取，保留未指定分片的负值。
void decode(rgw_bucket_shard& b, bufferlist::const_iterator& bl);

inline std::ostream& operator<<(std::ostream& out, const rgw_bucket_shard& bs) {
  if (bs.shard_id <= 0) {
    return out << bs.bucket;
  }

  return out << bs.bucket << ":" << bs.shard_id;
}
