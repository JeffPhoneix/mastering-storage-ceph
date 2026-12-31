// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2018 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

#include "rgw_basic_types.h"
#include "rgw_tag.h"


// 对称流把一组区域组织为彼此可作为同步来源的成员。
struct rgw_sync_symmetric_group {
  // 组内编辑操作按此流标识定位成员集合。
  std::string id;
  // 同一区域只登记一次，构造双向关系时跳过自身。
  std::set<rgw_zone_id> zones;

  // 预留空组，供解码或追加后填写。
  rgw_sync_symmetric_group() {}
  // 以给定标识和成员快照创建对称流。
  rgw_sync_symmetric_group(const std::string& _id,
                           const std::set<rgw_zone_id> _zones) : id(_id), zones(_zones) {}


  // 将流标识和成员集合按版本一格式一起保存。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(id, bl);
    encode(zones, bl);
    ENCODE_FINISH(bl);
  }

  // 先恢复标识，再恢复该标识下的区域集合。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(id, bl);
    decode(zones, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  // 从策略中的命名组读取成员列表。
  void decode_json(JSONObj *obj);
};
WRITE_CLASS_ENCODER(rgw_sync_symmetric_group)

// 单向规则只描述一条从源区域到目标区域的数据流。
struct rgw_sync_directional_rule {
  // 对象数据来自这个区域。
  rgw_zone_id source_zone;
  // 此区域负责向源端拉取。
  rgw_zone_id dest_zone;

  // 按源在前、目标在后的顺序保存有向关系。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(source_zone, bl);
    encode(dest_zone, bl);
    ENCODE_FINISH(bl);
  }

  // 按原顺序解码以保留拉取方向。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(source_zone, bl);
    decode(dest_zone, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  // 从策略字段分别取得两个区域标识。
  void decode_json(JSONObj *obj);
};
WRITE_CLASS_ENCODER(rgw_sync_directional_rule)

// 展开后的管道端点可绑定单个区域，也可暂时保留全区域通配。
struct rgw_sync_bucket_entity {
  // 绑定后的区域标识，缺失本身不表示全选。
  std::optional<rgw_zone_id> zone; /* define specific zones */
  // 桶未指定或某个字段为空时，该范围可以继续匹配。
  std::optional<rgw_bucket> bucket; /* define specific bucket */

  // 任一侧为空都兼容，只有两侧都有值时才要求相等。
  static bool match_str(const std::string& s1, const std::string& s2) { /* empty std::string is wildcard */
    return (s1.empty() ||
            s2.empty() ||
            s1 == s2);
  }

  // 全选允许任意区域通过，绑定到具体数据流时清除。
  bool all_zones{false};

  // 默认端点既未绑定区域也未开启全选。
  rgw_sync_bucket_entity() {}
  // 未提供桶时仍保存一个空桶值，后续可按桶名判断是否需要绑定。
  rgw_sync_bucket_entity(const rgw_zone_id& _zone,
                         std::optional<rgw_bucket> _bucket) : zone(_zone),
                                                              bucket(_bucket.value_or(rgw_bucket())) {}

  // 只判断两个可选值是否存在，空桶名也可能返回真。
  bool specific() const {
    return zone && bucket;
  }

  // 持久化时分别保留全选状态、单区域和桶的可选性。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(all_zones, bl);
    encode(zone, bl);
    encode(bucket, bl);
    ENCODE_FINISH(bl);
  }

  // 直接还原三个字段，不在这里绑定当前区域或桶。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(all_zones, bl);
    decode(zone, bl);
    decode(bucket, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  // 单端点输入使用区域标识和一条桶键。
  void decode_json(JSONObj *obj);

  // 为需要值类型的调用者提供空桶作为缺省值。
  rgw_bucket get_bucket() const {
    return bucket.value_or(rgw_bucket());
  }

  // 返回保留通配含义的桶键文本。
  std::string bucket_key() const;

  // 检查此端点是否接受给定区域。
  bool match_zone(const rgw_zone_id& z) const {
    // 全选优先于端点中的具体区域。
    if (all_zones) {
      return true;
    }
    // 未全选且未绑定区域时没有可匹配项。
    if (!zone) {
      return false;
    }

    // 已绑定的区域只接受相同标识。
    return (*zone == z);
  }

  // 用当前数据流的实际区域收窄端点。
  void apply_zone(const rgw_zone_id& z) {
    // 清除全选以使后续判断受新区域限制。
    all_zones = false;
    zone = z;
  }

  // 实例标识仅在两边都指定时才区分同名桶。
  static bool match_bucket_id(const std::string& bid1, const std::string& bid2) {
    return (bid1.empty() || bid2.empty() || (bid1 == bid2));
  }

  // 判断两个可选桶条件是否兼容。
  bool match_bucket(std::optional<rgw_bucket> b) const {
    // 查询未指定桶时只需考虑其他维度。
    if (!b) {
      return true;
    }

    // 端点未限制桶时接受任何查询桶。
    if (!bucket) {
      return true;
    }

    // 租户、桶名和实例三个条件须同时兼容。
    return (match_str(bucket->tenant, b->tenant) &&
            match_str(bucket->name, b->name) &&
            match_bucket_id(bucket->bucket_id, b->bucket_id));
  }

  // 用对端提供的区域和桶筛选当前端点。
  bool match(const rgw_sync_bucket_entity& entity) const {
    // 对端未提供区域时仅比较桶，跳过本端区域限制。
    if (!entity.zone) {
      return match_bucket(entity.bucket);
    }
    // 给出区域时必须和桶条件一起命中。
    return (match_zone(*entity.zone) && match_bucket(entity.bucket));
  }

  // 有序容器按字段排序，通配匹配不意味着两个端点是同一个键。
  const bool operator<(const rgw_sync_bucket_entity& e) const {
    // 全选端点排在未全选端点之后。
    if (all_zones && !e.all_zones) {
      return false;
    }
    if (!all_zones && e.all_zones) {
      return true;
    }
    // 全选状态相同时先比较可选区域。
    if (zone < e.zone) {
      return true;
    }
    if (e.zone < zone) {
      return false;
    }
    // 区域也等价时由桶决定次序。
    return (bucket < e.bucket);
  }

  // 仅在本端桶名尚未确定时接纳传入的整个桶。
  void apply_bucket(std::optional<rgw_bucket> _b);
};
WRITE_CLASS_ENCODER(rgw_sync_bucket_entity)

// 过滤标签以完整键值对作为集合元素。
struct rgw_sync_pipe_filter_tag {
  // 键相同的标签在排序时相邻。
  std::string key;
  // 空值参与精确匹配，不表示接受该键的任意值。
  std::string value;

  // 以两个空字段开始解析单条标签。
  rgw_sync_pipe_filter_tag() {}
  // 文本构造不返回解析错误，空输入会留下默认字段。
  rgw_sync_pipe_filter_tag(const std::string& s) {
    from_str(s);
  }
  // 已分离的对象标签可直接作为查找键。
  rgw_sync_pipe_filter_tag(const std::string& _key,
                           const std::string& _value) : key(_key),
                                                   value(_value) {}

  // 键和值分开编码，内容可以包含分隔符。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(key, bl);
    encode(value, bl);
    ENCODE_FINISH(bl);
  }

  // 按字段恢复标签，无需重新解析文本。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(key, bl);
    decode(value, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  // 从具名字段取得完整标签对。
  void decode_json(JSONObj *obj);

  // 空输入返回假，无值后缀时不会清除已有值。
  bool from_str(const std::string& s);

  // 集合按键再按值排序，因此同键异值可同时存在。
  bool operator<(const rgw_sync_pipe_filter_tag& t) const {
    // 键不同时直接确定次序。
    if (key < t.key) {
      return true;
    }
    if (t.key < key) {
      return false;
    }
    // 仅键相同时再比较值。
    return (value < t.value);
  }

  // 直接与文本比较的结果不能替代集合查找，含等号时首项比较失败。
  bool operator==(const std::string& s) const;
};
WRITE_CLASS_ENCODER(rgw_sync_pipe_filter_tag)

// 源端过滤器独立描述对象名和标签两类限制。
struct rgw_sync_pipe_filter {
  // 缺省表示不限制名称，显式空串同样匹配全部名称但保留配置状态。
  std::optional<std::string> prefix;
  // 非空时对象至少命中一个键值对才通过标签检查。
  std::set<rgw_sync_pipe_filter_tag> tags;

  // 提供新前缀优先，只有缺少新值时才按删除标志清空。
  void set_prefix(std::optional<std::string> opt_prefix,
                  bool prefix_rm);
  // 先删除后添加，同一标签同时出现时最终存在。
  void set_tags(std::list<std::string>& tags_add,
                std::list<std::string>& tags_rm);

  // 将前缀与标签集合编码到管道参数中。
  void encode(bufferlist& bl) const;
  // 从同一版本的过滤器记录恢复两项条件。
  void decode(bufferlist::const_iterator& bl);

  void dump(ceph::Formatter *f) const;
  // 读取可选前缀和结构化标签列表。
  void decode_json(JSONObj *obj);

  // 按配置字段判断包含关系，本端无标签时标签部分恒成立。
  bool is_subset_of(const rgw_sync_pipe_filter& f) const;

  // 判断是否需要按对象标签筛选。
  bool has_tags() const;
  // 判断是否设置了前缀，包括显式空串。
  bool has_prefix() const;
  // 将一条文本标签拆分后按集合键查找。
  bool check_tag(const std::string& s) const;
  // 使用已经拆开的键和值进行精确匹配。
  bool check_tag(const std::string& k, const std::string& v) const;
  // 文本列表任一项命中或未设标签限制时放行。
  bool check_tags(const std::vector<std::string>& tags) const;
  // 直接检查对象标签映射，无需拼装文本。
  bool check_tags(const RGWObjTags::tag_map_t& tags) const;
  // 仅判断名称，调用方仍需单独检查标签。
  bool check_prefix(const std::string& obj_name) const;
};
WRITE_CLASS_ENCODER(rgw_sync_pipe_filter)

// 目标端可请求改写副本的访问控制所有者。
struct rgw_sync_pipe_acl_translation {
  // 用户模式下非空的新所有者必须与目标桶所有者一致。
  rgw_user owner;

  // 保存要赋给副本的用户标识。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(owner, bl);
    ENCODE_FINISH(bl);
  }

  // 恢复所有者配置，权限由执行复制的一侧验证。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(owner, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  // 从目标访问控制配置读取用户标识。
  void decode_json(JSONObj *obj);

  // 所有者变化意味着先前选定的转换参数已不适用。
  bool operator==(const rgw_sync_pipe_acl_translation& aclt) const {
    return (owner == aclt.owner);
  }
};
WRITE_CLASS_ENCODER(rgw_sync_pipe_acl_translation)

// 源端参数决定哪些对象可以参与复制。
struct rgw_sync_pipe_source_params {
  // 同一过滤器用于写入时判断导出和拉取时选择规则。
  rgw_sync_pipe_filter filter;

  // 把对象过滤条件封装为独立的源端记录。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(filter, bl);
    ENCODE_FINISH(bl);
  }

  // 从源端记录取回过滤器。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(filter, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  // 读取管道源端嵌套的过滤条件。
  void decode_json(JSONObj *obj);
};
WRITE_CLASS_ENCODER(rgw_sync_pipe_source_params)

// 目标参数决定副本的所有者转换和存储类别。
struct rgw_sync_pipe_dest_params {
  // 未设置时此规则不要求替换所有者。
  std::optional<rgw_sync_pipe_acl_translation> acl_translation;
  // 拉取时若尚无目标放置规则，可用此值指定存储类别。
  std::optional<std::string> storage_class;

  // 分别保存两项覆盖设置是否存在及其内容。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(acl_translation, bl);
    encode(storage_class, bl);
    ENCODE_FINISH(bl);
  }

  // 按所有者转换、存储类别的顺序恢复覆盖项。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(acl_translation, bl);
    decode(storage_class, bl);
    DECODE_FINISH(bl);
  }

  // 即使传入空字符串也会使可选存储类别有值。
  void set_storage_class(const std::string& sc) {
    storage_class = sc;
  }

  // 用用户标识更新目标所有者转换。
  void set_owner(const rgw_user& owner) {
    // 空用户表示撤销整项转换。
    if (owner.empty()){
      acl_translation.reset();
    } else {
      // 重新构造转换记录并写入新所有者。
      acl_translation.emplace();
      acl_translation->owner = owner;
    }
  }

  void dump(ceph::Formatter *f) const;
  // 读取两项可独立指定的目标配置。
  void decode_json(JSONObj *obj);

  // 拉取时复核两项写入参数，任一变化都可能触发重新选参。
  bool operator==(const rgw_sync_pipe_dest_params& rhs) const {
    return (acl_translation == rhs.acl_translation &&
	    storage_class == rhs.storage_class);
  }
};
WRITE_CLASS_ENCODER(rgw_sync_pipe_dest_params)

// 一条管道同时携带筛选条件、写入选项和执行身份。
struct rgw_sync_pipe_params {
  // 选择对象时检查源端过滤器。
  rgw_sync_pipe_source_params source;
  // 拉取时可把此快照与实际对象标签选出的目标参数比较。
  rgw_sync_pipe_dest_params dest;
  // 执行模式决定是否按指定用户校验目标桶复制权限。
  enum Mode {
    // 默认采用系统模式。
    MODE_SYSTEM = 0,
    // 用户模式要求提供执行用户并检查其复制权限。
    MODE_USER = 1,
  } mode{MODE_SYSTEM};
  // 同时匹配多条候选规则时数值较大者优先，缺省为零。
  int32_t priority{0};
  // 执行复制的用户与目标副本要改写成的所有者分开保存。
  std::optional<rgw_user> user;

  // 版本一记录依次保存两端参数、优先级、模式和用户。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(source, bl);
    encode(dest, bl);
    encode(priority, bl);
    // 模式固定占一个字节，不依赖枚举的内存宽度。
    encode((uint8_t)mode, bl);
    // 未指定用户时写空用户作为占位，不额外写可选标志。
    encode(user.value_or(rgw_user()), bl);
    ENCODE_FINISH(bl);
  }

  // 按固定字段顺序恢复管道参数。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(source, bl);
    decode(dest, bl);
    decode(priority, bl);
    // 先按单字节读模式，再转为枚举，不检查取值范围。
    uint8_t m;
    decode(m, bl);
    mode = (Mode)m;
    { // decode user
      // 用临时用户区分空占位与实际身份。
      rgw_user _user;
      decode(_user, bl);
      // 仅非空身份会赋值，复用实例时空占位不会清掉原用户。
      if (!_user.empty()) {
        user = _user;
      }
    }
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  // 从策略文本恢复模式和用户，缺少系统模式文本时按用户模式解析。
  void decode_json(JSONObj *obj);
};
WRITE_CLASS_ENCODER(rgw_sync_pipe_params)

// 展开后的单条管道连接一对端点，端点仍可能含通配条件。
struct rgw_sync_bucket_pipe {
  // 来自配置管道的标识，同一配置展开的多个组合共享此值。
  std::string id;
  // 读取对象的一端。
  rgw_sync_bucket_entity source;
  // 接收副本的一端。
  rgw_sync_bucket_entity dest;

  // 保存该组合独立的过滤与写入参数副本。
  rgw_sync_pipe_params params;

  // 两端都具有区域和桶值时成立，不检查桶名是否非空。
  bool specific() const {
    return source.specific() && dest.specific();
  }

  // 将标识、两个单端点和参数作为一条记录写出。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(id, bl);
    encode(source, bl);
    encode(dest, bl);
    encode(params, bl);
    ENCODE_FINISH(bl);
  }

  // 还原已展开的端点组合，无需再做区域笛卡尔积。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(id, bl);
    decode(source, bl);
    decode(dest, bl);
    decode(params, bl);
    DECODE_FINISH(bl);
  }

  // 依次按标识、源端和目标端排序，参数不参与区分。
  const bool operator<(const rgw_sync_bucket_pipe& p) const {
    // 不同标识首先决定管道次序。
    if (id < p.id) {
      return true;
    }
    if (id >p.id) {
      return false;
    }
    // 同名管道继续比较来源。
    if (source < p.source) {
      return true;
    }
    if (p.source < source) {
      return false;
    }
    // 仅来源也等价时才比较目标。
    return (dest < p.dest);
  }

  void dump(ceph::Formatter *f) const;
  // 从单端点格式读取一对端点及其执行参数。
  void decode_json(JSONObj *obj);
};
WRITE_CLASS_ENCODER(rgw_sync_bucket_pipe)

// 配置中的一侧可选多个区域，这些区域共用同一桶条件。
struct rgw_sync_bucket_entities {
  // 租户、名称和实例可分别留空作为通配。
  std::optional<rgw_bucket> bucket; /* define specific bucket */
  // 实际匹配在集合缺失时还要检查全选标志，缺失本身不足以匹配。
  std::optional<std::set<rgw_zone_id> > zones; /* define specific zones, if not set then all zones */

  // 全选展开成一个通配端点，由具体区域流补齐。
  bool all_zones{false};


  // 保存桶条件、显式区域集合和独立的全选标志。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(bucket, bl);
    encode(zones, bl);
    encode(all_zones, bl);
    ENCODE_FINISH(bl);
  }

  // 按多区域格式还原选择条件，保留缺失集合与空集合的差别。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(bucket, bl);
    decode(zones, bl);
    decode(all_zones, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  // 读取桶键并识别只含星号的全选区域集合。
  void decode_json(JSONObj *obj);

  // 在展开前检查桶条件是否兼容，不检查区域。
  bool match_bucket(std::optional<rgw_bucket> b) const {
    // 未提供查询桶时保留这一侧的所有桶候选。
    if (!b) {
      return true;
    }

    // 配置未限定桶时任何桶都可参与。
    if (!bucket) {
      return true;
    }

    // 三个字段分别容许空值，任一具体字段冲突都会排除该桶。
    return (rgw_sync_bucket_entity::match_str(bucket->tenant, b->tenant) &&
            rgw_sync_bucket_entity::match_str(bucket->name, b->name) &&
            rgw_sync_bucket_entity::match_str(bucket->bucket_id, b->bucket_id));
  }

  // 合并显式区域，遇到星号就改为全选并停止。
  void add_zones(const std::vector<rgw_zone_id>& new_zones);
  // 先取消全选再删显式成员，不支持从全选中只排除某一区域。
  void remove_zones(const std::vector<rgw_zone_id>& rm_zones);
  // 未给出的字段保留，星号清空该字段的约束。
  void set_bucket(std::optional<std::string> tenant,
                  std::optional<std::string> bucket_name,
                  std::optional<std::string> bucket_id);
  // 按可选参数的存在性移除对应限制，不按原值匹配。
  void remove_bucket(std::optional<std::string> tenant,
                     std::optional<std::string> bucket_name,
                     std::optional<std::string> bucket_id);

  // 确认区域是否可作为这一侧的数据流端点。
  bool match_zone(const rgw_zone_id& zone) const {
    // 没有显式集合时由全选标志决定是否放行。
    if (!zones) {
      if (all_zones) {
	return true;
      }
      // 两种选择都没有时不接受任何区域。
      return false;
    }

    // 集合存在时只按成员判断，空集合不匹配任何区域。
    return (zones->find(zone) != zones->end());
  }

  // 每个显式区域产生一个端点，全选则保留一个通配端点。
  std::vector<rgw_sync_bucket_entity> expand() const;

  // 展开时以空桶代表尚未指定的桶。
  rgw_bucket get_bucket() const {
    return bucket.value_or(rgw_bucket());
  }

  // 把缺省桶或空桶名转换为带星号的桶键。
  static std::string bucket_key(std::optional<rgw_bucket> b);

  // 切换全选状态，关闭全选不会恢复此前的区域列表。
  void set_all_zones(bool state) {
    all_zones = state;
    // 开启全选必须撤销优先参与匹配的显式集合。
    if (all_zones) {
      zones.reset();
    }
  }
};
WRITE_CLASS_ENCODER(rgw_sync_bucket_entities)

// 一条配置描述多组源和目标端点之间共用的同步规则。
struct rgw_sync_bucket_pipes {
  // 组内编辑时按标识查找或移除此配置。
  std::string id;
  // 源区域及允许读取的桶。
  rgw_sync_bucket_entities source;
  // 目标区域及接收副本的桶。
  rgw_sync_bucket_entities dest;

  // 源与目标的每种配对都继承这些参数。
  rgw_sync_pipe_params params;

  // 保存未展开的两侧集合，避免把组合重复写入策略。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(id, bl);
    encode(source, bl);
    encode(dest, bl);
    encode(params, bl);
    ENCODE_FINISH(bl);
  }

  // 按多端点记录恢复配置，具体配对留给流管理器。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(id, bl);
    decode(source, bl);
    decode(dest, bl);
    decode(params, bl);
    DECODE_FINISH(bl);
  }

  // 同一源端必须同时接受给定区域和桶。
  bool match_source(const rgw_zone_id& zone, std::optional<rgw_bucket> b) const {
    return (source.match_zone(zone) && source.match_bucket(b));
  }

  // 判断该区域和桶是否可接收副本。
  bool match_dest(const rgw_zone_id& zone, std::optional<rgw_bucket> b) const {
    return (dest.match_zone(zone) && dest.match_bucket(b));
  }

  // 任一方向命中即可进入本地候选列表，不能跨端拼接区域和桶。
  bool contains_zone_bucket(const rgw_zone_id& zone, std::optional<rgw_bucket> b) const {
    return (match_source(zone, b) || match_dest(zone, b));
  }

  void dump(ceph::Formatter *f) const;
  // 从策略数组元素读取多区域管道。
  void decode_json(JSONObj *obj);

  // 返回两侧端点的全部配对，任一侧为空就没有组合。
  std::vector<rgw_sync_bucket_pipe> expand() const;

  // 将另一侧的具名桶分别追加到来源和目标集合，不清空已有结果。
  void get_potential_related_buckets(const rgw_bucket& bucket,
                                     std::set<rgw_bucket> *sources,
                                     std::set<rgw_bucket> *dests) const;
};
WRITE_CLASS_ENCODER(rgw_sync_bucket_pipes)

std::ostream& operator<<(std::ostream& os, const rgw_sync_bucket_entity& e);
std::ostream& operator<<(std::ostream& os, const rgw_sync_bucket_pipe& pipe);
std::ostream& operator<<(std::ostream& os, const rgw_sync_bucket_entities& e);
std::ostream& operator<<(std::ostream& os, const rgw_sync_bucket_pipes& pipe);

/*
 * define data flow between zones. Symmetrical: zones sync from each other.
 * Directional: one zone fetches data from another.
 */
// 汇集同一策略组内可供桶管道使用的区域关系。
struct rgw_sync_data_flow_group {
  // 每个成员组内部可相互同步，不自动连通不同组。
  std::vector<rgw_sync_symmetric_group> symmetrical;
  // 每条规则只允许指定方向，反向需要另行描述。
  std::vector<rgw_sync_directional_rule> directional;

  // 同时保存对称组和有向边，两类关系互不覆盖。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(symmetrical, bl);
    encode(directional, bl);
    ENCODE_FINISH(bl);
  }

  // 分别读回两类关系，保留各自的配置顺序。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(symmetrical, bl);
    decode(directional, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  // 从两个独立列表恢复区域拓扑。
  void decode_json(JSONObj *obj);

  // 两类列表都为空时，流管理器可回退到上层提供的默认流。
  bool empty() const {
    return (symmetrical.empty() && directional.empty());
  }

  // 取得或追加同名对称组，输出地址只在向量元素有效期间可用。
  bool find_or_create_symmetrical(const std::string& flow_id, rgw_sync_symmetric_group **flow_group);
  // 缺省区域列表删除整组，指定列表则仅删成员并清理空组。
  void remove_symmetrical(const std::string& flow_id, std::optional<std::vector<rgw_zone_id> > zones);
  // 按有序区域对取得或追加单向规则，返回组内元素地址。
  bool find_or_create_directional(const rgw_zone_id& source_zone, const rgw_zone_id& dest_zone, rgw_sync_directional_rule **flow_group);
  // 仅删除首条方向一致的规则。
  void remove_directional(const rgw_zone_id& source_zone, const rgw_zone_id& dest_zone);

  // 用指定成员替换全部对称组，不清除单向规则。
  void init_default(const std::set<rgw_zone_id>& zones);
};
WRITE_CLASS_ENCODER(rgw_sync_data_flow_group)


// 策略组将区域拓扑、桶管道和共同的启用状态绑定在一起。
struct rgw_sync_policy_group {
  // 策略以该标识索引组，和组内的流标识相互独立。
  std::string id;

  // 组内有明确拓扑时优先使用，实际方向仍受上层策略限制。
  rgw_sync_data_flow_group data_flow; /* override data flow, however, will not be able to
                                                        add new flows that don't exist at higher level */
  // 每条配置可进一步限定两端区域、桶和对象条件。
  std::vector<rgw_sync_bucket_pipes> pipes; /* if not defined then applies to all
                                                              buckets (DR sync) */

  // 组状态决定候选管道能否进入生效集合。
  enum Status {
    // 无法识别的状态文本转换到此值。
    UNKNOWN     = 0,  /* ? */
    // 命中的禁止规则优先于允许或启用规则。
    FORBIDDEN   = 1,  /* sync not allowed */
    // 允许下层启用，仅取已启用管道时跳过此状态。
    ALLOWED     = 2,  /* sync allowed */
    // 该组主动启用符合条件的管道，仍需排除被禁止的组合。
    ENABLED     = 3,  /* sync should happen */
  } status;

  // 保存整组配置，状态跟在管道列表之后。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(id, bl);
    encode(data_flow, bl);
    encode(pipes, bl);
    // 状态按无符号三十二位整数编码，与单字节执行模式不同。
    encode((uint32_t)status, bl);
    ENCODE_FINISH(bl);
  }

  // 先还原拓扑和管道，再读取整组状态。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(id, bl);
    decode(data_flow, bl);
    decode(pipes, bl);
    // 直接将四字节状态值转为枚举，未走文本合法性检查。
    uint32_t s;
    decode(s, bl);
    status = (Status)s;
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  // 解码组内容，无法识别的状态保留为未知。
  void decode_json(JSONObj *obj);

  // 只接受三种小写状态文本，失败也会改变当前状态。
  bool set_status(const std::string& s) {
    // 禁止匹配的同步关系。
    if (s == "forbidden") {
      status = rgw_sync_policy_group::Status::FORBIDDEN;
    // 允许关系存在但不主动启用。
    } else if (s == "allowed") {
      status = rgw_sync_policy_group::Status::ALLOWED;
    // 让匹配关系参与已启用管道的选择。
    } else if (s == "enabled") {
      status = rgw_sync_policy_group::Status::ENABLED;
    } else {
      // 未知文本覆盖旧状态，同时报告转换失败。
      status = rgw_sync_policy_group::Status::UNKNOWN;
      return false;
    }

    return true;
  }

  // 按标识返回组内管道，禁止创建且未命中时输出指针不变。
  bool find_pipe(const std::string& pipe_id, bool create, rgw_sync_bucket_pipes **pipe);
  // 删除首条同名配置，缺失时保持原状。
  void remove_pipe(const std::string& pipe_id);

  // 从本组全部管道收集候选关联，不按组状态过滤。
  void get_potential_related_buckets(const rgw_bucket& bucket,
                                     std::set<rgw_bucket> *sources,
                                     std::set<rgw_bucket> *dests) const;

};
WRITE_CLASS_ENCODER(rgw_sync_policy_group)

// 一份同步策略以组为单位组织区域关系和桶复制规则。
struct rgw_sync_policy_info {
  // 按策略组标识索引，文本解码遇到重复键时保留已有项。
  std::map<std::string, rgw_sync_policy_group> groups;

  // 二进制格式直接保存组映射，包括其索引键。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(groups, bl);
    ENCODE_FINISH(bl);
  }

  // 从二进制记录恢复组映射，不经过文本数组转换。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(groups, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<rgw_sync_policy_info> generate_test_instances();
  // 将组数组按各组标识并入当前映射。
  void decode_json(JSONObj *obj);

  // 这里只判断有无组，不判断组是否启用或是否有管道。
  bool empty() const {
    return groups.empty();
  }

  // 任意组显式列出单向边就成立，可同时存在对称组。
  bool is_directional() const {
    // 遍历配置中的所有组，不按组状态筛选。
    for (auto& item : groups) {
      auto& group = item.second;
      // 找到第一条单向关系即可结束。
      if (!group.data_flow.directional.empty()) {
        return true;
      }
    }
    return false;
  }

  // 检查配置是否含源端过滤条件，无需展开区域组合。
  bool has_filter() const {
    // 所有组都参与检查，包括未启用的组。
    for (auto& item : groups) {
      auto& group = item.second;
      // 逐条查看管道自身的源端条件。
      for (auto& p : group.pipes) {
        auto& filter = p.params.source.filter;
        // 显式空前缀也算配置了过滤器，标签则至少需要一项。
        if (filter.has_prefix() || filter.has_tags()) {
          return true;
        }
      }
    }
    return false;
  }

  // 为桶同步提示累加全部组中的具名来源和目标。
  void get_potential_related_buckets(const rgw_bucket& bucket,
                                     std::set<rgw_bucket> *sources,
                                     std::set<rgw_bucket> *dests) const;
};
WRITE_CLASS_ENCODER(rgw_sync_policy_info)


