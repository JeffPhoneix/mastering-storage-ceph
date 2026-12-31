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
#include <set>
#include <map>
#include <list>
#include <boost/optional.hpp>

#include <fmt/format.h>

#include "include/types.h"
#include "rgw_bucket_layout.h"
#include "rgw_zone_features.h"
#include "rgw_pool_types.h"
#include "rgw_acl_types.h"
#include "rgw_placement_types.h"

#include "common/Formatter.h"

class JSONObj;

// 这些名称区分配置对象、名称索引和默认入口，实际读写还需选定根池。
namespace rgw_zone_defaults {

// 站点名称索引以站点名为后缀，内容指向站点 ID。
extern std::string zone_names_oid_prefix;
// 旧版区域配置对象沿用独立的名称前缀。
extern std::string region_info_oid_prefix;
// 域名称索引把可读名称关联到域 ID。
extern std::string realm_names_oid_prefix;
// 站点组详情对象按 ID 定位，与按名称查询的索引分开。
extern std::string zone_group_info_oid_prefix;
// 域详情对象使用域 ID 拼接对象名。
extern std::string realm_info_oid_prefix;
// 旧版默认区域记录的对象名。
extern std::string default_region_info_oid;
// 默认站点组记录以此为基础区分所属域。
extern std::string default_zone_group_info_oid;
// 旧版区域映射表使用单独的对象名。
extern std::string region_map_oid;
// 默认域记录提供未指定域时的查询入口。
extern std::string default_realm_info_oid;
// 初始化默认站点组时使用的名称。
extern std::string default_zonegroup_name;
// 初始化默认站点时使用的名称。
extern std::string default_zone_name;
// 按站点组名查 ID 时使用的索引前缀。
extern std::string zonegroup_names_oid_prefix;
// 站点配置对象的默认根池。
extern std::string RGW_DEFAULT_ZONE_ROOT_POOL;
// 站点组配置对象的默认根池。
extern std::string RGW_DEFAULT_ZONEGROUP_ROOT_POOL;
// 域配置对象的默认根池。
extern std::string RGW_DEFAULT_REALM_ROOT_POOL;
// 保存多站点配置周期的默认根池。
extern std::string RGW_DEFAULT_PERIOD_ROOT_POOL;
// 可用池列表的对象名声明。
extern std::string avail_pools;
// 为站点生成对象数据池名时拼接的默认后缀。
extern std::string default_storage_pool_suffix;

} /* namespace rgw_zone_defaults */

// 按名读取配置需先取这条索引，再用其中的 ID 读取详情。
struct RGWNameToId {
  // 名称已包含在索引对象名中，值只保存被引用对象的 ID。
  std::string obj_id;

  // 将名称索引的值写成独立的第 1 版记录。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(obj_id, bl);
    ENCODE_FINISH(bl);
  }

  // 只还原目标 ID，详情是否存在要由下一次读取确认。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(obj_id, bl);
    DECODE_FINISH(bl);
  }

  void dump(Formatter *f) const;
  // 从 JSON 的 obj_id 字段导入索引值。
  void decode_json(JSONObj *obj);
  static std::list<RGWNameToId> generate_test_instances();
};
WRITE_CLASS_ENCODER(RGWNameToId)

// 默认入口和名称索引分别寻址，读取后都按 ID 查找配置详情。
struct RGWDefaultSystemMetaObjInfo {
  // 入口所在的对象决定此 ID 指向域、站点组还是站点。
  std::string default_id;

  // 写入默认选择，切换默认项无需在此复制目标配置。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(default_id, bl);
    ENCODE_FINISH(bl);
  }

  // 读取默认 ID，调用方还需检查详情读取是否成功。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(default_id, bl);
    DECODE_FINISH(bl);
  }

  void dump(Formatter *f) const;
  // 从 JSON 的 default_id 字段恢复默认选择。
  void decode_json(JSONObj *obj);
};
WRITE_CLASS_ENCODER(RGWDefaultSystemMetaObjInfo)

// 一个站点内，放置规则可为每个存储类别单独指定数据池和压缩算法。
struct RGWZoneStorageClass {
  // 类别存在时仍可缺少数据池，此时按类查询会得到空池。
  boost::optional<rgw_pool> data_pool;
  // 未设置算法时查询返回空串，站点参数层将其解释为不压缩。
  boost::optional<std::string> compression_type;

  // 两个可选字段各自编码有无值，允许只配置其中一项。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(data_pool, bl);
    encode(compression_type, bl);
    ENCODE_FINISH(bl);
  }

  // 按数据池、压缩算法的顺序恢复两个可选值。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(data_pool, bl);
    decode(compression_type, bl);
    DECODE_FINISH(bl);
  }

  void dump(Formatter *f) const;
  // 从同一类别的 JSON 对象读取池和压缩配置。
  void decode_json(JSONObj *obj);
  static std::list<RGWZoneStorageClass> generate_test_instances();
};
WRITE_CLASS_ENCODER(RGWZoneStorageClass)

// 管理一条本地放置规则的类别表，并缓存标准类别的地址。
class RGWZoneStorageClasses {
  // 键为存储类别名，节点持有实际配置。
  std::map<std::string, RGWZoneStorageClass> m;

  /* in memory only */
  // 指针借用本表的 STANDARD 节点，替换整张表后需要重新绑定。
  RGWZoneStorageClass *standard_class;

public:
  // 即使尚未指定池，也先建立可供回退的标准类别。
  RGWZoneStorageClasses() {
    standard_class = &m[RGW_STORAGE_CLASS_STANDARD];
  }
  // 复制配置值后取新表中的地址，避免副本依赖源对象的寿命。
  RGWZoneStorageClasses(const RGWZoneStorageClasses& rhs) {
    m = rhs.m;
    standard_class = &m[RGW_STORAGE_CLASS_STANDARD];
  }
  // 赋值会替换原有节点，旧的标准类别地址不能继续沿用。
  RGWZoneStorageClasses& operator=(const RGWZoneStorageClasses& rhs) {
    m = rhs.m;
    standard_class = &m[RGW_STORAGE_CLASS_STANDARD];
    return *this;
  }

  // 返回表内引用，调用方需确保标准节点仍存在。
  const RGWZoneStorageClass& get_standard() const {
    return *standard_class;
  }

  // 按原始键精确查询，空串在这里不会转换为 STANDARD。
  bool find(const std::string& sc, const RGWZoneStorageClass** pstorage_class) const {
    auto iter = m.find(sc);
    // 未命中时不写输出参数，调用方只能在成功后使用它。
    if (iter == m.end()) {
      return false;
    }
    // 命中时输出节点内的借用地址，删除该节点会使地址失效。
    *pstorage_class = &iter->second;
    return true;
  }

  // 校验规则时允许省略类别，显式名称才要求表中存在对应键。
  bool exists(const std::string& sc) const {
    if (sc.empty()) {
      return true;
    }
    // 只检查键是否存在，不验证该类是否配有数据池。
    auto iter = m.find(sc);
    return (iter != m.end());
  }

  // 只读遍历直接引用当前表，包含构造时补入的标准类别。
  const std::map<std::string, RGWZoneStorageClass>& get_all() const {
    return m;
  }

  // 可写引用允许直接改表，调用方须避免删除缓存所指的标准节点。
  std::map<std::string, RGWZoneStorageClass>& get_all() {
    return m;
  }

  // 按提供的字段增量更新类别，空指针保留原配置。
  void set_storage_class(const std::string& sc, const rgw_pool* data_pool, const std::string* compression_type) {
    const std::string *psc = &sc;
    // 省略类别名时把改动归入标准类别。
    if (sc.empty()) {
      psc = &RGW_STORAGE_CLASS_STANDARD;
    }
    // 即使两个参数都为空指针，也会为新名称建立条目。
    RGWZoneStorageClass& storage_class = m[*psc];
    // 传入池时复制池值，表内不保留调用方的指针。
    if (data_pool) {
      storage_class.data_pool = *data_pool;
    }
    // 非空指针指向空串时也会覆盖原算法。
    if (compression_type) {
      storage_class.compression_type = *compression_type;
    }
  }

  // 只忽略空名称，显式删除 STANDARD 会使缓存指针失效。
  void remove_storage_class(const std::string& sc) {
    if (!sc.empty()) {
      m.erase(sc);
    }
  }

  // 持久化整张类别表，进程内的节点地址不写入记录。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(m, bl);
    ENCODE_FINISH(bl);
  }

  // 从二进制表重建类别配置和标准类别缓存。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(m, bl);
    // 旧表若缺少 STANDARD，下标访问会补入默认构造的节点。
    standard_class = &m[RGW_STORAGE_CLASS_STANDARD];
    DECODE_FINISH(bl);
  }

  void dump(Formatter *f) const;
  // 按 JSON 字段名逐项导入类别后重新绑定标准节点。
  void decode_json(JSONObj *obj);
  static std::list<RGWZoneStorageClasses> generate_test_instances();
};
WRITE_CLASS_ENCODER(RGWZoneStorageClasses)

// 站点组给出逻辑放置目标，各站点用此配置落实到本地池。
struct RGWZonePlacementInfo {
  // 桶索引对象所在的池，独立于各存储类别的数据池。
  rgw_pool index_pool;
  // 带额外数据标记的对象优先使用此池。
  rgw_pool data_extra_pool; /* if not set we should use data_pool */
  // 按类别解析普通对象的数据池和压缩算法。
  RGWZoneStorageClasses storage_classes;
  // 桶创建时使用的索引类型，和索引分片数分开配置。
  rgw::BucketIndexType index_type;
  // 允许写入路径把首段数据放进对象头。
  bool inline_data;

  // 新配置采用普通索引并允许内联，解码旧记录时未读到的字段保留原值。
  RGWZonePlacementInfo() : index_type(rgw::BucketIndexType::Normal), inline_data(true) {}

  // 在旧版单池布局之后追加类别表和内联开关，兼容旧读者。
  void encode(bufferlist& bl) const {
    ENCODE_START(8, 1, bl);
    // 池按字符串形式写入，解码时再解析池名和命名空间。
    encode(index_pool.to_str(), bl);
    // 从当前标准类别提取旧格式所需的唯一数据池。
    rgw_pool standard_data_pool = get_data_pool(RGW_STORAGE_CLASS_STANDARD);
    encode(standard_data_pool.to_str(), bl);
    // 额外池保留原始配置，空值留到选池时再回退。
    encode(data_extra_pool.to_str(), bl);
    // 索引类型固定用 32 位无符号整数表示。
    encode((uint32_t)index_type, bl);
    // 旧格式只有一个压缩算法槽位，同样取标准类别。
    std::string standard_compression_type = get_compression_type(RGW_STORAGE_CLASS_STANDARD);
    encode(standard_compression_type, bl);
    // 完整表保留其他类别以及各字段是否设置的信息。
    encode(storage_classes, bl);
    // 第 8 版在类别表之后记录内联策略。
    encode(inline_data, bl);
    ENCODE_FINISH(bl);
  }

  // 根据记录版本选择单池转换或直接恢复完整类别表。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(8, bl);
    std::string index_pool_str;
    std::string data_pool_str;
    // 先解析各版共有的索引池和旧格式数据池，保持后续读取位置一致。
    decode(index_pool_str, bl);
    index_pool = rgw_pool(index_pool_str);
    decode(data_pool_str, bl);
    rgw_pool standard_data_pool(data_pool_str);
    // 第 4 版起才有独立的额外数据池。
    if (struct_v >= 4) {
      std::string data_extra_pool_str;
      decode(data_extra_pool_str, bl);
      data_extra_pool = rgw_pool(data_extra_pool_str);
    }
    // 第 5 版起从固定宽度整数恢复索引类型。
    if (struct_v >= 5) {
      uint32_t it;
      decode(it, bl);
      index_type = (rgw::BucketIndexType)it;
    }
    std::string standard_compression_type;
    // 第 6 版起才有单独保存的标准压缩算法。
    if (struct_v >= 6) {
      decode(standard_compression_type, bl);
    }
    // 第 7 版起以类别表为准，前面读取的兼容字段不覆盖表项。
    if (struct_v >= 7) {
      decode(storage_classes, bl);
    } else {
      // 旧记录只构造标准类别，空算法通过空指针跳过更新。
      storage_classes.set_storage_class(RGW_STORAGE_CLASS_STANDARD, &standard_data_pool,
                                        (!standard_compression_type.empty() ? &standard_compression_type : nullptr));
    }
    // 第 8 版以前没有内联开关，新建实例沿用开启状态。
    if (struct_v >= 8) {
      decode(inline_data, bl);
    }
    DECODE_FINISH(bl);
  }
  // 额外数据不按请求类别选池，未配置专用池时取标准池。
  const rgw_pool& get_data_extra_pool() const {
    // 静态空池为缺少标准池的情况提供可长期引用的返回值。
    static rgw_pool no_pool;
    // 专用池为空才查询标准类别的可选数据池。
    if (data_extra_pool.empty()) {
      return storage_classes.get_standard().data_pool.get_value_or(no_pool);
    }
    return data_extra_pool;
  }
  // 普通数据先按类别精确查找，只有缺少整个类别时才回退。
  const rgw_pool& get_data_pool(const std::string& sc) const {
    const RGWZoneStorageClass *storage_class;
    static rgw_pool no_pool;

    // 未命中类别时返回标准池，标准池也未设置则返回空池。
    if (!storage_classes.find(sc, &storage_class)) {
      return storage_classes.get_standard().data_pool.get_value_or(no_pool);
    }

    // 已命中但未配池时直接返回空池，不能据此推断会写入标准池。
    return storage_class->data_pool.get_value_or(no_pool);
  }
  // 通过显式标准键取得默认数据池。
  const rgw_pool& get_standard_data_pool() const {
    return get_data_pool(RGW_STORAGE_CLASS_STANDARD);
  }

  // 压缩配置按原始类别查询，缺失时不继承标准类别的算法。
  const std::string& get_compression_type(const std::string& sc) const {
    const RGWZoneStorageClass *storage_class;
    static std::string no_compression;

    // 找不到类别时返回可安全引用的静态空串。
    if (!storage_classes.find(sc, &storage_class)) {
      return no_compression;
    }
    // 找到类别但未设置算法时也返回空串。
    return storage_class->compression_type.get_value_or(no_compression);
  }

  // 供本地放置校验使用，省略类别与显式指定未知类别的结果不同。
  bool storage_class_exists(const std::string& sc) const {
    return storage_classes.exists(sc);
  }

  void dump(Formatter *f) const;
  // 导入类别表后，旧 JSON 的单池和压缩字段仍可覆盖标准项。
  void decode_json(JSONObj *obj);
  static std::list<RGWZonePlacementInfo> generate_test_instances();

};
WRITE_CLASS_ENCODER(RGWZonePlacementInfo)

// 站点组向成员公布的站点描述，供网关建立连接和判断同步方向。
struct RGWZone {
  // 站点组以此 ID 标识成员，兼容策略也用它记录数据流端点。
  std::string id;
  // 旧同步配置按名称匹配来源，不能直接用站点 ID 替代。
  std::string name;
  // 其他网关连接本站点时可选的服务地址。
  std::list<std::string> endpoints; // std::vector?
  // 二进制布局保留元数据日志标志，不能从此位推断同步进度。
  bool log_meta;
  // 增删站点时会按组内是否有多个成员更新数据日志标志。
  bool log_data;
  // 指示本站点是否只读，独立于允许从哪些站点同步。
  bool read_only;
  // 源站点使用的同步模块类型，服务层据此检查能否导出数据。
  std::string tier_type;
  // 重定向时用此键查站点连接表，空串表示未指定目的地。
  std::string redirect_zone;

/**
 * Represents the number of shards for the bucket index object, a value of zero
 * indicates there is no sharding. By default (no sharding, the name of the object
 * is '.dir.{marker}', with sharding, the name is '.dir.{marker}.{sharding_id}',
 * sharding_id is zero-based value. It is not recommended to set a too large value
 * (e.g. thousand) as it increases the cost for bucket listing.
 */
  // 桶索引的分片配置，零表示不分片，与同步日志分片无关。
  uint32_t bucket_index_max_shards;

  // pre-shard buckets on creation to enable some write-parallelism by default,
  // delay the need to reshard as the bucket grows, and (in multisite) get some
  // bucket index sharding where dynamic resharding is not supported
  // 新站点默认给桶索引预分配 11 个分片。
  static constexpr uint32_t default_bucket_index_max_shards = 11;

  // 为真时接受任意来源名称，无需命中下面的集合。
  bool sync_from_all;
  // 关闭 sync_from_all 后，仅匹配集合中的源站点名。
  std::set<std::string> sync_from; /* list of zones to sync from */

  // 本站点声明支持的特性，站点组是否启用还需单独判断。
  rgw::zone_features::set supported_features;

  // 新建站点默认可写、关闭两个日志标志并允许所有来源。
  RGWZone()
    : log_meta(false), log_data(false), read_only(false),
      bucket_index_max_shards(default_bucket_index_max_shards),
      sync_from_all(true) {}

  // 保持早期字段的顺序，新版站点属性依次追加到记录末尾。
  void encode(bufferlist& bl) const {
    ENCODE_START(8, 1, bl);
    // 名称和地址组成最早版本已有的连接信息。
    encode(name, bl);
    encode(endpoints, bl);
    // 两个日志位按元数据、数据的固定顺序保存。
    encode(log_meta, bl);
    encode(log_data, bl);
    // 分片数早于独立 ID 和只读标志加入记录。
    encode(bucket_index_max_shards, bl);
    encode(id, bl);
    encode(read_only, bl);
    // 同步模块类型后紧跟来源选择开关和名称集合。
    encode(tier_type, bl);
    encode(sync_from_all, bl);
    encode(sync_from, bl);
    // 最后保存重定向目标和本站点支持的特性。
    encode(redirect_zone, bl);
    encode(supported_features, bl);
    ENCODE_FINISH(bl);
  }

  // 先恢复站点名，再按版本读取后续字段，缺失的可选字段保留实例原值。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(8, bl);
    decode(name, bl);
    // 第 4 版以前没有独立 ID，用名称维持旧站点的标识。
    if (struct_v < 4) {
      id = name;
    }
    decode(endpoints, bl);
    // 第 2 版开始同时保存两个日志标志。
    if (struct_v >= 2) {
      decode(log_meta, bl);
      decode(log_data, bl);
    }
    // 第 3 版开始覆盖构造时的桶索引分片设置。
    if (struct_v >= 3) {
      decode(bucket_index_max_shards, bl);
    }
    // 第 4 版起可区分站点名和 ID，并声明只读状态。
    if (struct_v >= 4) {
      decode(id, bl);
      decode(read_only, bl);
    }
    // 第 5 版起可指定同步模块类型。
    if (struct_v >= 5) {
      decode(tier_type, bl);
    }
    // 第 6 版起才有来源限制，新实例读取更早记录时默认接受所有来源。
    if (struct_v >= 6) {
      decode(sync_from_all, bl);
      decode(sync_from, bl);
    }
    // 第 7 版起可指定重定向站点。
    if (struct_v >= 7) {
      decode(redirect_zone, bl);
    }
    // 第 8 版起显式记录站点支持的特性集合。
    if (struct_v >= 8) {
      decode(supported_features, bl);
    }
    DECODE_FINISH(bl);
  }
  void dump(Formatter *f) const;
  // JSON 缺少 ID 时也使用名称，缺少来源开关时按允许所有来源导入。
  void decode_json(JSONObj *obj);
  static std::list<RGWZone> generate_test_instances();

  // 只返回配置中的只读标志，具体操作由调用方判定是否可执行。
  bool is_read_only() const { return read_only; }

  // 在目标站点上按源站点名筛选，服务层还会检查源模块的导出能力。
  bool syncs_from(const std::string& zone_name) const {
    // 开关为真时短路，关闭且集合为空时不接受任何来源。
    return (sync_from_all || sync_from.find(zone_name) != sync_from.end());
  }

  // 按特性名查本站点的能力声明。
  bool supports(std::string_view feature) const {
    return supported_features.contains(feature);
  }
};
WRITE_CLASS_ENCODER(RGWZone)

// 兼容旧区域配置的默认站点组记录。
struct RGWDefaultZoneGroupInfo {
  // 保存默认站点组的选择值，也可由旧区域字段填充。
  std::string default_zonegroup;

  // 将默认站点组作为单个字符串写入第 1 版记录。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(default_zonegroup, bl);
    ENCODE_FINISH(bl);
  }

  // 只取出默认选择，站点组详情不在此记录内。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(default_zonegroup, bl);
    DECODE_FINISH(bl);
  }
  void dump(Formatter *f) const;
  // 新字段为空时再尝试旧 JSON 字段 default_region。
  void decode_json(JSONObj *obj);
  //todo: implement ceph-dencoder
};
WRITE_CLASS_ENCODER(RGWDefaultZoneGroupInfo)

// 云分层上传时把源 ACL 中的被授权者映射到目标端身份。
struct RGWTierACLMapping {
  // 目标授权头使用的身份类型，默认按规范用户 ID 表示。
  ACLGranteeTypeEnum type{ACL_TYPE_CANON_USER};
  // 用于匹配源对象授权条目的键。
  std::string source_id;
  // 写入远端授权头的用户 ID、邮箱或组 URI。
  std::string dest_id;

  // 默认构造供配置解析逐项填充。
  RGWTierACLMapping() = default;

  // 已知两端标识时按值保存映射，类型描述目标端的表示方式。
  RGWTierACLMapping(ACLGranteeTypeEnum t,
             const std::string& s,
             const std::string& d) : type(t),
  source_id(s),
  dest_id(d) {}

  // 从分层参数中的单条 ACL 配置提取目标类型和两端标识。
  void init(const JSONFormattable& config) {
    const std::string& t = config["type"];

    // 邮箱类型在上传时生成 emailAddress 授权项。
    if (t == "email") {
      type = ACL_TYPE_EMAIL_USER;
    // URI 指定被授权的组。
    } else if (t == "uri") {
      type = ACL_TYPE_GROUP;
    // 缺失或未识别的类型都按规范用户处理。
    } else {
      type = ACL_TYPE_CANON_USER;
    }

    // 上层以非空源标识为键，同源的新配置会覆盖旧映射。
    source_id = config["source_id"];
    dest_id = config["dest_id"];
  }

  // 固定以 32 位类型码开头，随后按源、目标顺序保存标识。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode((uint32_t)type, bl);
    encode(source_id, bl);
    encode(dest_id, bl);
    ENCODE_FINISH(bl);
  }

  // 恢复授权类型和映射方向，供生成目标端授权头时使用。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    uint32_t it;
    decode(it, bl);
    // 直接转换类型码，此处不校验是否属于已知枚举。
    type = (ACLGranteeTypeEnum)it;
    decode(source_id, bl);
    decode(dest_id, bl);
    DECODE_FINISH(bl);
  }
  void dump(Formatter *f) const;
  // JSON 使用类型字符串，未识别时同样回退到规范用户。
  void decode_json(JSONObj *obj);
};
WRITE_CLASS_ENCODER(RGWTierACLMapping)

// 控制访问远端 S3 桶时桶名在请求地址中的位置。
enum HostStyle {
  // 桶名作为请求路径的一部分。
  PathStyle = 0,
  // 桶名作为主机名的一部分。
  VirtualStyle = 1,
};

// 云端迁移和恢复共用这组连接、目标命名及传输参数。
struct RGWZoneGroupPlacementTierS3 {
#define DEFAULT_MULTIPART_SYNC_PART_SIZE (32 * 1024 * 1024)
  // 远端 S3 服务地址，供分层请求建立连接。
  std::string endpoint;
  // 访问远端所用的凭据，会随分层配置一起序列化。
  RGWAccessKey key;
  // 远端连接使用的区域，与建桶时的位置约束分开保存。
  std::string region;
  // 默认通过路径指定目标桶。
  HostStyle host_style{PathStyle};
  // 上传对象时请求的远端存储类别。
  std::string target_storage_class;
  // 创建目标桶时可写入请求体的位置约束。
  std::string location_constraint;

  /* Should below be bucket/zone specific?? */
  // 共享桶模式下的目标名称模板，留空时由站点组和类别生成。
  std::string target_path;
  // 开启后按源桶生成目标桶名，关闭时多个源桶可共用目标桶。
  bool target_by_bucket{false};
  // 分桶模式的名称模板，未包含桶名占位符时会追加源桶名。
  std::string target_by_bucket_prefix;
  // 以源被授权者为键，构造远端授权时跳过未命中的条目。
  std::map<std::string, RGWTierACLMapping> acl_mappings;

  // 按字节配置分段上传阈值，默认 32 MiB，达到生效阈值即走分段路径。
  uint64_t multipart_sync_threshold{DEFAULT_MULTIPART_SYNC_PART_SIZE};
  // 分段大小的配置下限以字节计，传输时还会结合服务限制和对象大小调整。
  uint64_t multipart_min_part_size{DEFAULT_MULTIPART_SYNC_PART_SIZE};

  // 按传入字段更新连接和传输参数，分段数值解析失败时恢复默认值。
  int update_params(const JSONFormattable& config);
  // 仅清除指定参数，指定 ACL 时按源标识逐条移除映射。
  int clear_params(const JSONFormattable& config);
  // 展开站点组和类别并转小写，分桶模式还会替换源桶、租户及所有者占位符。
  std::string make_target_bucket_name(const std::string& zonegroup_name,
                                      const std::string& storage_class,
                                      const std::string& bucket_name,
                                      const std::string& tenant,
                                      const std::string& owner = {}) const;

  // 以第 3 版保存远端参数，新增的分桶选项排在旧字段之后。
  void encode(bufferlist& bl) const {
    ENCODE_START(3, 1, bl);
    // 连接地址、凭据和区域按顺序写入同一记录。
    encode(endpoint, bl);
    encode(key, bl);
    encode(region, bl);
    // 寻址方式使用固定的 32 位表示。
    encode((uint32_t)host_style, bl); // XXX kill C-style casts
    // 先保存远端类别与目标模板，再保存授权映射。
    encode(target_storage_class, bl);
    encode(target_path, bl);
    encode(acl_mappings, bl);
    // 依次保存切换上传方式的阈值和计算分段大小的下限。
    encode(multipart_sync_threshold, bl);
    encode(multipart_min_part_size, bl);
    // 建桶位置约束之后才是分桶开关与前缀。
    encode(location_constraint, bl);
    encode(target_by_bucket, bl);
    encode(target_by_bucket_prefix, bl);
    ENCODE_FINISH(bl);
  }

  // 先读取各版本共有的连接和上传配置，再按版本补齐命名参数。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(3, bl);
    decode(endpoint, bl);
    decode(key, bl);
    decode(region, bl);

    uint32_t it;
    // 从 32 位数值恢复寻址枚举，不经过 JSON 的字符串匹配。
    decode(it, bl);
    host_style = (HostStyle)it; // XXX can't this be HostStyle(it)?

    // 按写入顺序恢复对象类别、桶名模板和授权映射。
    decode(target_storage_class, bl);
    decode(target_path, bl);
    decode(acl_mappings, bl);
    // 两个字节数分别控制何时分段以及每段多大。
    decode(multipart_sync_threshold, bl);
    decode(multipart_min_part_size, bl);

    // 第 2 版起才保存远端建桶位置约束。
    if (struct_v >= 2) {
      decode(location_constraint, bl);
    }
    // 第 3 版起支持按源桶命名，新实例读取旧记录时沿用共享桶模式。
    if (struct_v >= 3) {
      decode(target_by_bucket, bl);
      decode(target_by_bucket_prefix, bl);
    }

    DECODE_FINISH(bl);
  }
  void dump(Formatter *f) const;
  // JSON 仅在 host_style 为 virtual 时选用虚拟主机寻址。
  void decode_json(JSONObj *obj);
};
WRITE_CLASS_ENCODER(RGWZoneGroupPlacementTierS3)

// 远端归档恢复请求用此枚举决定是否指定取回档位。
enum GlacierRestoreTierType : uint8_t {
  // 显式请求标准取回。
  Standard = 0,
  // 显式请求加急取回。
  Expedited = 1,
  // 省略取回档位参数，仍可发出恢复请求。
  NoTier = 2,
};

// 归档层在通用 S3 配置之外单独指定远端恢复策略。
struct RGWZoneGroupTierS3Glacier {
#define DEFAULT_GLACIER_RESTORE_DAYS 1
  // 远端恢复请求的 Days 值，默认保留可取回副本一天。
  uint64_t glacier_restore_days = DEFAULT_GLACIER_RESTORE_DAYS;
  // 默认显式请求标准取回，只有 NoTier 会省略档位。
  GlacierRestoreTierType glacier_restore_tier_type{Standard};

  // 更新远端恢复参数，天数解析失败时重置为一天。
  int update_params(const JSONFormattable& config);
  // 按指定键将天数或取回档位恢复为默认值。
  int clear_params(const JSONFormattable& config);

  // 将远端保留天数和取回枚举一起存入归档扩展记录。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(glacier_restore_days, bl);
    encode(glacier_restore_tier_type, bl);
    ENCODE_FINISH(bl);
  }

  // 按写入顺序恢复天数和档位，不影响本地读穿恢复期限。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(glacier_restore_days, bl);
    decode(glacier_restore_tier_type, bl);
    DECODE_FINISH(bl);
  }
  void dump(Formatter *f) const;
  // JSON 中除 Expedited 和 NoTier 外的取值均按标准取回解释。
  void decode_json(JSONObj *obj);
  static std::list<RGWZoneGroupTierS3Glacier> generate_test_instances() {
    std::list<RGWZoneGroupTierS3Glacier> o;
    o.emplace_back();
    o.back().glacier_restore_days = 2;
    o.back().glacier_restore_tier_type = GlacierRestoreTierType::Expedited;
    return o;
  }
};
WRITE_CLASS_ENCODER(RGWZoneGroupTierS3Glacier)


// 放置分层使用固定的类型名，编码和解码据此决定附加配置的布局。
struct RGWTierType {
  // 普通云端 S3 分层只需要通用连接和传输参数。
  static constexpr const char* CLOUD_S3 = "cloud-s3";
  // 归档分层复用 S3 传输，并附加远端恢复参数。
  static constexpr const char* CLOUD_S3_GLACIER = "cloud-s3-glacier";
 
  // 仅识别这两个完整类型名，大小写不同也不匹配。
  static bool is_tier_type_supported(const std::string& t) {
    return ((t == CLOUD_S3) || (t == CLOUD_S3_GLACIER));
  }
};

// 一个逻辑存储类别的云分层策略，决定迁移后在本地保留什么以及如何恢复。
struct RGWZoneGroupPlacementTier {
#define DEFAULT_READ_THROUGH_RESTORE_DAYS 1

  // 类型名决定记录中是否存在 S3 配置及归档扩展。
  std::string tier_type;
  // 本地规则用此类别标识云分层，远端上传类别由 S3 参数另行指定。
  std::string storage_class;
  // 关闭时生命周期迁移成功后走本地删除路径，开启才可能保留对象头。
  bool retain_head_object = false;
  // 已启用版本控制的桶还需打开此项，才会把当前版本保留为云端对象占位记录。
  bool retain_current_version = false;

  // 按分层类型组织后端参数，当前两种云分层共享同一成员。
  struct _tier {
    // 迁移与恢复均由这组参数定位远端桶并建立连接。
    RGWZoneGroupPlacementTierS3 s3;
  } t;

  // 允许读取云端占位对象时触发恢复，关闭时读穿请求返回对象状态错误。
  bool allow_read_through = false;
  // 读穿恢复得到的本地副本保留天数，独立于远端归档取回天数。
  uint64_t read_through_restore_days = 1;
  // 恢复写回本地时选用的存储类别，默认写入标准类别。
  std::string restore_storage_class = RGW_STORAGE_CLASS_STANDARD;

  // 仅归档类型才在二进制记录中附带这组远端取回选项。
  RGWZoneGroupTierS3Glacier s3_glacier;

  // 更新时若未保留对象头却请求保留当前版本，返回 -EINVAL，前序改动不会回滚。
  int update_params(const JSONFormattable& config);
  // 清除保留对象头选项时一并关闭当前版本保留，再按类型清理后端参数。
  int clear_params(const JSONFormattable& config);

  // 第 5 版按类型选择可选区段，并把当前版本保留开关放在末尾。
  void encode(bufferlist& bl) const {
    ENCODE_START(5, 1, bl);
    // 先写类型、类别和保留对象头的开关，使解码端能判断后续布局。
    encode(tier_type, bl);
    encode(storage_class, bl);
    encode(retain_head_object, bl);
    // 普通和归档两类 S3 目标都先保存连接及上传配置。
    if (is_tier_type_s3()) {
      encode(t.s3, bl);
    }
    // 读穿开关、本地保留天数和恢复类别对两类目标共用。
    encode(allow_read_through, bl);
    encode(read_through_restore_days, bl);
    encode(restore_storage_class, bl);
    // 只有归档类型才写远端取回参数，否则下一个字段就是版本保留开关。
    if (is_tier_type_s3_glacier()) {
      encode(s3_glacier, bl);
    }
    // 该位与保留对象头的开关分开存储，读取时不会自动联动。
    encode(retain_current_version, bl);
    ENCODE_FINISH(bl);
  }

  // 版本决定读穿字段与 S3 配置的先后顺序，类型决定可选区段是否存在。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(5, bl);
    // 从各版共有的前缀取得后续分支所需的类型名。
    decode(tier_type, bl);
    decode(storage_class, bl);
    decode(retain_head_object, bl);
    // 第 1 版没有读穿参数，只有普通云端类型带 S3 配置。
    if (struct_v == 1) {
      if (tier_type == RGWTierType::CLOUD_S3) {
        decode(t.s3, bl);
      }
    // 第 2 版先读读穿开关和天数，再按类型读取连接配置。
    } else if (struct_v == 2) {
      decode(allow_read_through, bl);
      decode(read_through_restore_days, bl);
      // 这里仍只匹配普通 S3 类型，不能套用新版的两类判断。
      if (tier_type == RGWTierType::CLOUD_S3) {
        decode(t.s3, bl);
      }
    // 第 3 版起先读可选的 S3 配置，再读公共的读穿参数。
    } else if (struct_v >= 3) {
      // 两类云端目标在此处都有通用 S3 记录。
      if (is_tier_type_s3()) {
        decode(t.s3, bl);
      }
      // 即使没有 S3 区段，也要消费这两个公共字段。
      decode(allow_read_through, bl);
      decode(read_through_restore_days, bl);
    }
    // 第 4 版起显式指定恢复到本地的存储类别。
    if (struct_v >= 4) {
      decode(restore_storage_class, bl);
      // 同版起归档类型在本地类别之后另存远端恢复策略。
      if (is_tier_type_s3_glacier()) {
        decode(s3_glacier, bl);
      }
    }
    // 第 5 版才单独记录当前版本保留策略，新实例读取旧记录时默认关闭。
    if (struct_v >= 5) {
      decode(retain_current_version, bl);
    }
    DECODE_FINISH(bl);
  }

  // 判断能否使用通用 S3 参数，归档类型也满足此条件。
  bool is_tier_type_s3() const {
    return (tier_type ==  RGWTierType::CLOUD_S3 ||
            tier_type == RGWTierType::CLOUD_S3_GLACIER);
  }

  // 仅归档类型需要额外的远端取回配置。
  bool is_tier_type_s3_glacier() const {
    return (tier_type == RGWTierType::CLOUD_S3_GLACIER);
  }

  void dump(Formatter *f) const;
  // 按类型导入通用 S3 和归档区段，保留开关直接从 JSON 读取。
  void decode_json(JSONObj *obj);
  static std::list<RGWZoneGroupPlacementTier> generate_test_instances() {
    std::list<RGWZoneGroupPlacementTier> o;
    o.emplace_back();
    o.emplace_back();
    o.back().tier_type = RGWTierType::CLOUD_S3;
    o.back().storage_class = RGW_STORAGE_CLASS_STANDARD;
    o.back().allow_read_through = false;
    o.back().restore_storage_class = RGW_STORAGE_CLASS_STANDARD;
    o.back().s3_glacier.glacier_restore_days = 2;
    o.back().s3_glacier.glacier_restore_tier_type = GlacierRestoreTierType::Expedited;
    return o;
  }
};
WRITE_CLASS_ENCODER(RGWZoneGroupPlacementTier)

// 站点组公布放置目标及访问条件，各站点另行配置对应的物理池。
struct RGWZoneGroupPlacementTarget {
  // 放置规则用此名称关联站点组目标和本地放置表。
  std::string name;
  // 允许使用目标的用户放置标签，集合为空表示不限制标签。
  std::set<std::string> tags;
  // 目标声明的存储类别集合，本地站点仍需具备所选类别的配置。
  std::set<std::string> storage_classes;
  // 按规则的存储类别查云分层策略，找不到时分层查询返回 -ENOENT。
  std::map<std::string, RGWZoneGroupPlacementTier> tier_targets;

  // 只判断用户的放置标签是否满足目标要求，不检查本地池。
  bool user_permitted(const std::list<std::string>& user_tags) const {
    // 目标未要求标签时，无标签用户也可以使用。
    if (tags.empty()) {
      return true;
    }
    // 逐个检查用户标签，任意一个与目标集合相交就通过。
    for (auto& rule : user_tags) {
      if (tags.find(rule) != tags.end()) {
        return true;
      }
    }
    // 有标签限制且无交集时拒绝，无标签用户也会走到这里。
    return false;
  }

  // 先保存目标名称和访问条件，再保存类别清单与云分层映射。
  void encode(bufferlist& bl) const {
    ENCODE_START(3, 1, bl);
    encode(name, bl);
    encode(tags, bl);
    // 类别集合和分层配置分别编码，声明类别不要求同时配置云端目标。
    encode(storage_classes, bl);
    encode(tier_targets, bl);
    ENCODE_FINISH(bl);
  }

  // 兼容只包含名称和标签的旧目标记录。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(3, bl);
    decode(name, bl);
    decode(tags, bl);
    // 第 2 版起才有显式的类别集合。
    if (struct_v >= 2) {
      decode(storage_classes, bl);
    }
    // 无论版本，只要当前集合为空就补入标准类别。
    if (storage_classes.empty()) {
      storage_classes.insert(RGW_STORAGE_CLASS_STANDARD);
    }
    // 第 3 版起才按存储类别恢复分层映射。
    if (struct_v >= 3) {
      decode(tier_targets, bl);
    }
    DECODE_FINISH(bl);
  }
  void dump(Formatter *f) const;
  // JSON 导入也会给空类别集合补入 STANDARD，再读取分层映射。
  void decode_json(JSONObj *obj);
  static std::list<RGWZoneGroupPlacementTarget> generate_test_instances() {
    std::list<RGWZoneGroupPlacementTarget> o;
    o.emplace_back();
    o.back().storage_classes.insert(RGW_STORAGE_CLASS_STANDARD);
    o.emplace_back();
    o.back().name = "target";
    o.back().tags.insert("tag1");
    o.back().tags.insert("tag2");
    o.back().storage_classes.insert("STANDARD_IA");
    o.back().tier_targets[RGWTierType::CLOUD_S3].tier_type = RGWTierType::CLOUD_S3;
    o.back().tier_targets[RGWTierType::CLOUD_S3].storage_class = RGW_STORAGE_CLASS_STANDARD;
    return o;
  }
};
WRITE_CLASS_ENCODER(RGWZoneGroupPlacementTarget)
