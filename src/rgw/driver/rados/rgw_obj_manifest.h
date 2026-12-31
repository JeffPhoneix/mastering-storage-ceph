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

#include <optional>
#include "rgw_zone_types.h"
#include "rgw_bucket_types.h"
#include "rgw_obj_types.h"
#include "rgw_placement_types.h"

#include "common/dout.h"
#include "common/Formatter.h"

class RGWSI_Zone;
struct RGWZoneGroup;
struct RGWZoneParams;
class RGWRados;

namespace rgw { namespace sal {
  class RadosStore;
} };

// 用同一选择器表示待解析的逻辑对象或已有的 RADOS 地址。
class rgw_obj_select {
  // 逻辑对象转为底层地址时按此规则选池。
  rgw_placement_rule placement_rule;
  // 保存桶、键及版本等逻辑身份。
  rgw_obj obj;
  // 已解析地址可直接交给底层读写。
  rgw_raw_obj raw_obj;
  // 标明当前应访问哪个成员，切换后旧成员可能仍有值。
  bool is_raw;

public:
  // 默认选择尚未填充的逻辑对象。
  rgw_obj_select() : is_raw(false) {}
  // 延迟到取得区域配置时再解析地址。
  explicit rgw_obj_select(const rgw_obj& _obj) : obj(_obj), is_raw(false) {}
  // 已知底层位置时跳过逻辑键转换。
  explicit rgw_obj_select(const rgw_raw_obj& _raw_obj) : raw_obj(_raw_obj), is_raw(true) {}
  // 复制放置规则和当前生效的那种地址。
  rgw_obj_select(const rgw_obj_select& rhs) {
    placement_rule = rhs.placement_rule;
    is_raw = rhs.is_raw;
    // 按来源标志选择有效成员，忽略另一成员的旧值。
    if (is_raw) {
      raw_obj = rhs.raw_obj;
    } else {
      obj = rhs.obj;
    }
  }

  // 仅逻辑表示能直接提供 RGW 对象身份。
  std::optional<rgw_obj> get_head_obj() const {
    // 原始地址不在这里反推出桶和用户键。
    if (is_raw) {
      return std::nullopt;
    } else {
      return obj;
    }
  }

  // 使用显式传入的区域配置解析数据池。
  rgw_raw_obj get_raw_obj(const RGWZoneGroup& zonegroup, const RGWZoneParams& zone_params) const;
  // 允许写入器通过存储驱动取得区域配置。
  rgw_raw_obj get_raw_obj(RGWRados* store) const;

  // 改用逻辑身份，放置规则仍由调用者另设。
  rgw_obj_select& operator=(const rgw_obj& rhs) {
    obj = rhs;
    is_raw = false;
    return *this;
  }

  // 切换到可直接使用的底层地址。
  rgw_obj_select& operator=(const rgw_raw_obj& rhs) {
    raw_obj = rhs;
    is_raw = true;
    return *this;
  }

  // 将本次寻址选定的头部或尾部规则绑定到选择器。
  void set_placement_rule(const rgw_placement_rule& rule) {
    placement_rule = rule;
  }
  void dump(Formatter *f) const;
};

// 显式清单用一项描述连续字节范围，逻辑起点另存为映射键。
struct RGWObjManifestPart {
  // 指向实际承载该范围的对象。
  rgw_obj loc;   /* the object where the data is located */
  // 此段在承载对象内部的起始字节位置。
  uint64_t loc_ofs;  /* the offset at that object where the data is located */
  // 从该内部位置开始可读取的字节数。
  uint64_t size;     /* the part size */

  // 空项从零开始，填充前没有有效数据。
  RGWObjManifestPart() : loc_ofs(0), size(0) {}

  // 按位置、内部偏移和长度保存显式范围。
  void encode(bufferlist& bl) const {
    ENCODE_START(2, 2, bl);
    encode(loc, bl);
    encode(loc_ofs, bl);
    encode(size, bl);
    ENCODE_FINISH(bl);
  }

  // 兼容旧版长度头并按相同顺序恢复底层范围。
  void decode(bufferlist::const_iterator& bl) {
     DECODE_START_LEGACY_COMPAT_LEN_32(2, 2, 2, bl);
     decode(loc, bl);
     decode(loc_ofs, bl);
     decode(size, bl);
     DECODE_FINISH(bl);
  }

  void dump(Formatter *f) const;
  static std::list<RGWObjManifestPart> generate_test_instances();
};
WRITE_CLASS_ENCODER(RGWObjManifestPart)

/*
 The manifest defines a set of rules for structuring the object parts.
 There are a few terms to note:
     - head: the head part of the object, which is the part that contains
       the first chunk of data. An object might not have a head (as in the
       case of multipart-part objects).
     - stripe: data portion of a single rgw object that resides on a single
       rados object.
     - part: a collection of stripes that make a contiguous part of an
       object. A regular object will only have one part (although might have
       many stripes), a multipart object might have many parts. Each part
       has a fixed stripe size, although the last stripe of a part might
       be smaller than that. Consecutive parts may be merged if their stripe
       value is the same.
*/

// 一条规则可覆盖连续多个具有相同布局的上传段。
struct RGWObjManifestRule {
  // 规则起始段号，普通对象使用零。
  uint32_t start_part_num;
  // 在整对象中的起始字节位置，普通尾部规则可晚于映射键零。
  uint64_t start_ofs;
  // 固定段长以字节计，零表示不按固定间距换段。
  uint64_t part_size; /* each part size, 0 if there's no part size, meaning it's unlimited */
  // 单个底层条带的字节容量，末条带可以更短。
  uint64_t stripe_max_size; /* underlying obj max size */
  // 非空时替代清单公共前缀来推导本段对象名。
  std::string override_prefix;

  // 默认规则尚未指定可用于推进的条带容量。
  RGWObjManifestRule() : start_part_num(0), start_ofs(0), part_size(0), stripe_max_size(0) {}
  // 同时指定编号基址、字节基址和两级切分大小。
  RGWObjManifestRule(uint32_t _start_part_num, uint64_t _start_ofs, uint64_t _part_size, uint64_t _stripe_max_size) :
                       start_part_num(_start_part_num), start_ofs(_start_ofs), part_size(_part_size), stripe_max_size(_stripe_max_size) {}

  // 保留旧版四个数值字段的顺序，末尾追加命名覆盖项。
  void encode(bufferlist& bl) const {
    ENCODE_START(2, 1, bl);
    encode(start_part_num, bl);
    encode(start_ofs, bl);
    encode(part_size, bl);
    encode(stripe_max_size, bl);
    encode(override_prefix, bl);
    ENCODE_FINISH(bl);
  }

  // 依据规则自己的版本恢复寻址参数。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(start_part_num, bl);
    decode(start_ofs, bl);
    decode(part_size, bl);
    decode(stripe_max_size, bl);
    // 第一版没有覆盖前缀，不能继续消耗后续字段。
    if (struct_v >= 2)
      decode(override_prefix, bl);
    DECODE_FINISH(bl);
  }
  void dump(Formatter *f) const;
  static std::list<RGWObjManifestRule> generate_test_instances();
};
WRITE_CLASS_ENCODER(RGWObjManifestRule)

// 随清单保存云端分层对象的放置与上传方式。
struct RGWObjTier {
    // 记录分层配置名称。
    std::string name;
    // 保存该层使用的区域组放置参数。
    RGWZoneGroupPlacementTier tier_placement;
    // 标记向该层上传时是否采用分段方式。
    bool is_multipart_upload{false};

    // 尚未指定分层配置时使用缺省名称。
    RGWObjTier(): name("none") {}

    // 将配置名称、放置参数和上传标记作为一个版本化单元保存。
    void encode(bufferlist& bl) const {
      ENCODE_START(2, 2, bl);
      encode(name, bl);
      encode(tier_placement, bl);
      encode(is_multipart_upload, bl);
      ENCODE_FINISH(bl);
    }

    // 从清单内嵌的分层记录恢复三项配置。
    void decode(bufferlist::const_iterator& bl) {
      DECODE_START_LEGACY_COMPAT_LEN(2, 2, 2, bl);
      decode(name, bl);
      decode(tier_placement, bl);
      decode(is_multipart_upload, bl);
      DECODE_FINISH(bl);
    }
    void dump(Formatter *f) const;
    static std::list<RGWObjTier> generate_test_instances();
};
WRITE_CLASS_ENCODER(RGWObjTier)

// 描述一个 RGW 对象的正文如何分布在头对象和各个尾条带上。
class RGWObjManifest {
protected:
  // 真值选择逐项寻址，否则根据规则推导位置。
  bool explicit_objs{false}; /* really old manifest? */
  // 键为整对象中的字节起点，值为底层范围。
  std::map<uint64_t, RGWObjManifestPart> objs;

  // 清单覆盖的数据总字节数，压缩后可小于原文长度。
  uint64_t obj_size{0};

  // 记录头对象的逻辑身份，即使正文全部位于尾部也要定位头对象。
  rgw_obj obj;
  // 实际保存在头对象中的正文字节数。
  uint64_t head_size{0};
  // 解析头对象所在数据池时使用。
  rgw_placement_rule head_placement_rule;

  // 头部可容纳的最大字节数，零允许全部正文放在尾部。
  uint64_t max_head_size{0};
  // 推导尾条带对象名时共用的前缀。
  std::string prefix;
  // 尾部可沿用复制前的桶和放置规则。
  rgw_bucket_placement tail_placement; /* might be different than the original bucket,
                                       as object might have been copied across pools */
  // 按逻辑偏移排序，查找时取不超过目标的最后一个键。
  std::map<uint64_t, RGWObjManifestRule> rules;

  // 尾部版本可独立于当前头对象版本。
  std::string tail_instance; /* tail object's instance */

  // 分层类型决定是否允许访问云端配置。
  std::string tier_type;
  // 保存具体层的参数及远端上传方式。
  RGWObjTier tier_config;

  // 展开条带位置后切换为显式表示。
  void convert_to_explicit(const DoutPrefixProvider *dpp, const RGWZoneGroup& zonegroup, const RGWZoneParams& zone_params);
  // 将两侧都转为显式布局后平移来源条目。
  int append_explicit(const DoutPrefixProvider *dpp, RGWObjManifest& m, const RGWZoneGroup& zonegroup, const RGWZoneParams& zone_params);
  // 从给定迭代器开始追加剩余规则，可统一指定覆盖前缀。
  void append_rules(RGWObjManifest& m, std::map<uint64_t, RGWObjManifestRule>::iterator& iter, std::string *override_prefix);

public:

  // 初始清单为空，尚无可供生成器使用的规则。
  RGWObjManifest() = default;
  // 拷贝构造与赋值沿用同一组字段。
  RGWObjManifest(const RGWObjManifest& rhs) {
    *this = rhs;
  }
  // 此赋值未复制头部放置规则，目标的该字段保持原值。
  RGWObjManifest& operator=(const RGWObjManifest& rhs) {
    // 同时保留寻址模式和显式条目。
    explicit_objs = rhs.explicit_objs;
    objs = rhs.objs;
    obj_size = rhs.obj_size;
    obj = rhs.obj;
    // 头部实际长度与容量分别复制。
    head_size = rhs.head_size;
    max_head_size = rhs.max_head_size;
    prefix = rhs.prefix;
    // 尾部位置、规则和版本共同决定现有条带的地址。
    tail_placement = rhs.tail_placement;
    rules = rhs.rules;
    tail_instance = rhs.tail_instance;
    // 分层类型与配置随清单一并复制。
    tier_type = rhs.tier_type;
    tier_config = rhs.tier_config;
    return *this;
  }

  // 返回可修改的条目表，操作该表本身不会切换模式。
  std::map<uint64_t, RGWObjManifestPart>& get_explicit_objs() {
    return objs;
  }


  // 接管外部条目表并设置其覆盖的总字节数。
  void set_explicit(uint64_t _size, std::map<uint64_t, RGWObjManifestPart>& _objs) {
    explicit_objs = true;
    // 交换后调用方拿到清单原先持有的表。
    objs.swap(_objs);
    set_obj_size(_size);
  }

  // 按段号、条带号与字节位置选取头对象或生成尾部地址。
  void get_implicit_location(uint64_t cur_part_id, uint64_t cur_stripe, uint64_t ofs,
                             const std::string *override_prefix, rgw_obj_select *location) const;

  // 供调用方检查规则数量和分布，不允许经此引用修改。
  const std::map<uint64_t, RGWObjManifestRule>& get_rules() const {
    return rules;
  }

  // 只清除推导规则，不重置已有大小或显式表。
  void clear_rules() {
    rules.clear();
  }

  // 普通写入用一条规则描述头部之后的全部条带。
  void set_trivial_rule(uint64_t tail_ofs, uint64_t stripe_max_size) {
    // 起始段号和固定段长都为零，尾部从给定字节偏移开始。
    RGWObjManifestRule rule(0, tail_ofs, 0, stripe_max_size);
    // 零键使生成器在尚未写满头部时就能取得规则。
    rules[0] = rule;
    // 用尾部起点同时限定头部最大长度。
    max_head_size = tail_ofs;
  }

  // 为单个上传段设置独立的条带布局。
  void set_multipart_part_rule(uint64_t stripe_max_size, uint64_t part_num) {
    RGWObjManifestRule rule(0, 0, 0, stripe_max_size);
    // 保留上传请求中的段号供后续合并和命名。
    rule.start_part_num = part_num;
    rules[0] = rule;
    // 最终逻辑对象的头部不承载该段正文。
    max_head_size = 0;
  }

  // 以第八版编码清单，兼容下限为第六版。
  void encode(bufferlist& bl) const {
    ENCODE_START(8, 6, bl);
    // 先写总长和显式表，再由模式位指明读取方式。
    encode(obj_size, bl);
    encode(objs, bl);
    encode(explicit_objs, bl);
    // 保存头部身份、已用空间和容量上限。
    encode(obj, bl);
    encode(head_size, bl);
    encode(max_head_size, bl);
    // 公共前缀配合规则表可重建隐式位置。
    encode(prefix, bl);
    encode(rules, bl);
    // 尾部同桶时只存标志，由解码端复用头部桶。
    bool encode_tail_bucket = !(tail_placement.bucket == obj.bucket);
    encode(encode_tail_bucket, bl);
    // 跨桶引用必须保留原尾部桶。
    if (encode_tail_bucket) {
      encode(tail_placement.bucket, bl);
    }
    // 版本是否相同单独判断，不能由同桶推断。
    bool encode_tail_instance = (tail_instance != obj.key.instance);
    encode(encode_tail_instance, bl);
    // 仅不同版本需要额外编码尾部实例。
    if (encode_tail_instance) {
      encode(tail_instance, bl);
    }
    // 分开保存头尾放置规则，允许二者落在不同池。
    encode(head_placement_rule, bl);
    encode(tail_placement.placement_rule, bl);
    // 第八版在末尾增加分层类型和配置。
    encode(tier_type, bl);
    encode(tier_config, bl);
    ENCODE_FINISH(bl);
  }

  // 按历史版本补齐旧对象缺少的布局信息。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START_LEGACY_COMPAT_LEN_32(8, 2, 2, bl);
    decode(obj_size, bl);
    decode(objs, bl);
    // 第三版起才显式记录模式和规则。
    if (struct_v >= 3) {
      decode(explicit_objs, bl);
      decode(obj, bl);
      decode(head_size, bl);
      decode(max_head_size, bl);
      decode(prefix, bl);
      decode(rules, bl);
    } else {
      // 更早的清单仅有逐项位置。
      explicit_objs = true;
      // 有首项时用其位置和长度推断头部及容量。
      if (!objs.empty()) {
        std::map<uint64_t, RGWObjManifestPart>::iterator iter = objs.begin();
        obj = iter->second.loc;
        head_size = iter->second.size;
        max_head_size = head_size;
      }
    }

    // 仅修复带非空头部且有显式条目的旧清单。
    if (explicit_objs && head_size > 0 && !objs.empty()) {
      /* patch up manifest due to issue 16435:
       * the first object in the explicit objs list might not be the one we need to access, use the
       * head object instead if set. This would happen if we had an old object that was created
       * when the explicit objs manifest was around, and it got copied.
       */
      rgw_obj& obj_0 = objs[0].loc;
      // 限于有对象名且无命名空间的首项，避免覆盖专用命名空间条带。
      if (!obj_0.get_oid().empty() && obj_0.key.ns.empty()) {
        objs[0].loc = obj;
        objs[0].size = head_size;
      }
    }

    // 第四版才开始单独保存尾部桶。
    if (struct_v >= 4) {
      // 第四、五版直接保存桶，第六版起先读存在标志。
      if (struct_v < 6) {
        decode(tail_placement.bucket, bl);
      } else {
        bool need_to_decode;
        decode(need_to_decode, bl);
        // 标志为真时读取独立桶信息。
        if (need_to_decode) {
          decode(tail_placement.bucket, bl);
        } else {
          // 省略桶字段表示沿用头对象所在桶。
          tail_placement.bucket = obj.bucket;
        }
      }
    }

    // 第五版开始可保存与头部不同的尾部版本。
    if (struct_v >= 5) {
      // 第五版无省略标志，直接读取实例。
      if (struct_v < 6) {
        decode(tail_instance, bl);
      } else {
        bool need_to_decode;
        decode(need_to_decode, bl);
        // 第六版起由标志决定是否消耗实例字段。
        if (need_to_decode) {
          decode(tail_instance, bl);
        } else {
          // 省略实例时从头对象恢复。
          tail_instance = obj.key.instance;
        }
      }
    } else { // old object created before 'tail_instance' field added to manifest
      // 更早版本也以头对象实例作为尾部版本。
      tail_instance = obj.key.instance;
    }

    // 第七版起恢复独立的头尾放置规则。
    if (struct_v >= 7) {
      decode(head_placement_rule, bl);
      decode(tail_placement.placement_rule, bl);
    }

    // 第八版起才有分层参数。
    if (struct_v >= 8) {
      decode(tier_type, bl);
      decode(tier_config, bl);
    }

    DECODE_FINISH(bl);
  }

  void dump(Formatter *f) const;
  static std::list<RGWObjManifest> generate_test_instances();

  // 追加另一份清单的范围，来源规则和表示方式可能被修改。
  int append(const DoutPrefixProvider *dpp, RGWObjManifest& m, const RGWZoneGroup& zonegroup,
             const RGWZoneParams& zone_params);

  // 返回规则副本，空规则表返回假。
  bool get_rule(uint64_t ofs, RGWObjManifestRule *rule) const;

  // 按当前寻址模式判断是否有布局，零字节对象也可能有规则。
  bool empty() const {
    if (explicit_objs)
      return objs.empty();
    return rules.empty();
  }

  // 供调用者判断能否使用隐式规则推导位置。
  bool has_explicit_objs() const {
    return explicit_objs;
  }

  // 判断是否存在头对象之外的数据位置。
  bool has_tail() const {
    if (explicit_objs) {
      // 只有一项时仍须核对它是否指向头对象。
      if (objs.size() == 1) {
        auto iter = objs.begin();
        const rgw_obj& o = iter->second.loc;
        return !(obj == o);
      }
      // 多项按有尾部处理，空表按无尾部处理。
      return (objs.size() >= 2);
    }
    // 规则模式只需比较总长和头部实际长度。
    return (obj_size > head_size);
  }

  // 更新头部身份、放置和已用字节数。
  void set_head(const rgw_placement_rule& placement_rule, const rgw_obj& _o, uint64_t _s) {
    head_placement_rule = placement_rule;
    obj = _o;
    head_size = _s;

    // 有正文的显式头部还要同步零偏移条目。
    if (explicit_objs && head_size > 0) {
      objs[0].loc = obj;
      objs[0].size = head_size;
    }
  }

  // 取得头对象逻辑身份，不解析底层池。
  const rgw_obj& get_obj() const {
    return obj;
  }

  // 同时设置尾部选池规则和生成对象名所需的桶。
  void set_tail_placement(const rgw_placement_rule& placement_rule, const rgw_bucket& _b) {
    tail_placement.placement_rule = placement_rule;
    tail_placement.bucket = _b;
  }

  // 返回尾条带寻址所需的桶与放置组合。
  const rgw_bucket_placement& get_tail_placement() const {
    return tail_placement;
  }

  // 读取独立于尾部的头对象放置规则。
  const rgw_placement_rule& get_head_placement_rule() const {
    return head_placement_rule;
  }

  // 为后续隐式寻址指定公共名称前缀。
  void set_prefix(const std::string& _p) {
    prefix = _p;
  }

  // 生成器据此判断是否已有调用者指定的命名。
  const std::string& get_prefix() const {
    return prefix;
  }

  // 让尾部继续指向指定版本的条带。
  void set_tail_instance(const std::string& _ti) {
    tail_instance = _ti;
  }

  // 取得重建尾对象键所用的版本。
  const std::string& get_tail_instance() const {
    return tail_instance;
  }

  // 只更新头部已用字节，不改变容量。
  void set_head_size(uint64_t _s) {
    head_size = _s;
  }

  // 更新清单末端，供写入推进和拼接收尾使用。
  void set_obj_size(uint64_t s) {
    obj_size = s;
  }

  // 取得遍历结束位置对应的总字节数。
  uint64_t get_obj_size() const {
    return obj_size;
  }

  // 取得实际头长，供读路径判定当前位置是否仍在头部。
  uint64_t get_head_size() const {
    return head_size;
  }

  // 取得切换到尾条带的容量边界。
  uint64_t get_max_head_size() const {
    return max_head_size;
  }

  // 调整头部容量，不自动改变已有正文长度。
  void set_max_head_size(uint64_t _max_head_size) {
    max_head_size = _max_head_size;
  }

  // 返回当前清单保存的层类型。
  const std::string& get_tier_type() {
      return tier_type;
  }

  // 普通云端 S3 和 Glacier 都使用这组分层配置。
  bool is_tier_type_s3() {
      return (tier_type == RGWTierType::CLOUD_S3 ||
              tier_type == RGWTierType::CLOUD_S3_GLACIER);
  }

  // 单独识别需要 Glacier 语义的分层类型。
  bool is_tier_type_s3_glacier() {
      return (tier_type == RGWTierType::CLOUD_S3_GLACIER);
  }

  // 只接受支持的类型，非法值保留先前设置。
  inline void set_tier_type(std::string value) {
      /* Only RGWTierType::CLOUD_S3 & RGWTierType::CLOUD_S3_GLACIER
       * tier-type are supported for now */
      if (RGWTierType::is_tier_type_supported(value)) {
        tier_type = value;
      }
  }

  // 设置配置前须先确定受支持的云端类型。
  inline void set_tier_config(RGWObjTier t) {
      /* Set only if tier_type set to RGWTierType::CLOUD_S3 or
       * RGWTierType::CLOUD_S3_GLACIER */
      // 类型不匹配时忽略整份配置。
      if (!is_tier_type_s3())
        return;

      // 名称、放置参数和上传方式一并更新。
      tier_config.name = t.name;
      tier_config.tier_placement = t.tier_placement;
      tier_config.is_multipart_upload = t.is_multipart_upload;
  }

  // 将云端配置复制到调用方提供的对象。
  inline const void get_tier_config(RGWObjTier* t) {
      // 非云端类型直接返回，输出对象保持原值。
      if (!is_tier_type_s3())
        return;

      t->name = tier_config.name;
      t->tier_placement = tier_config.tier_placement;
      t->is_multipart_upload = tier_config.is_multipart_upload;
  }

  // 以条带为步长遍历清单，同时保留所在上传段的边界。
  class obj_iterator {
    // 借用调用方的日志上下文。
    const DoutPrefixProvider *dpp;
    // 借用清单，遍历期间需保持清单及其表项有效。
    const RGWObjManifest *manifest = nullptr;
    // 当前段在整对象中的字节起点，同段不同条带共用。
    uint64_t part_ofs = 0;   /* where current part starts */
    // 当前条带的逻辑起点，可能早于查找位置。
    uint64_t stripe_ofs = 0; /* where current stripe starts */
    // 用于比较迭代进度的整对象字节偏移。
    uint64_t ofs = 0;        /* current position within the object */
    // 缓存按规则推导的条带长度。
    uint64_t stripe_size = 0;      /* current part size */

    // 当前上传段号，普通对象为零。
    int cur_part_id = 0;
    // 段内条带序号，参与底层对象命名。
    int cur_stripe = 0;
    // 缓存当前规则生效的前缀覆盖值。
    std::string cur_override_prefix;

    // 当前条带解析出的对象选择器。
    rgw_obj_select location;

    // 当前隐式规则决定段长及条带上限。
    std::map<uint64_t, RGWObjManifestRule>::const_iterator rule_iter;
    // 预留下一规则位置，跨段时检查是否应切换。
    std::map<uint64_t, RGWObjManifestRule>::const_iterator next_rule_iter;
    // 显式模式下直接指向当前范围。
    std::map<uint64_t, RGWObjManifestPart>::const_iterator explicit_iter;

    // 根据相邻映射键和总长更新显式遍历位置。
    void update_explicit_pos();

  public:
    // 默认游标尚未绑定清单。
    obj_iterator() = default;
    // 从整对象零偏移开始遍历。
    explicit obj_iterator(const DoutPrefixProvider *_dpp, const RGWObjManifest *_m)
      : obj_iterator(_dpp, _m, 0)
    {}
    // 绑定清单后立即根据指定偏移解析位置。
    obj_iterator(const DoutPrefixProvider *_dpp, const RGWObjManifest *_m, uint64_t _ofs) : dpp(_dpp), manifest(_m) {
      seek(_ofs);
    }
    // 在当前清单内重新定位并刷新条带信息。
    void seek(uint64_t ofs);

    // 前进一个条带，跨段时同步更新段号和规则。
    void operator++();
    // 相等判断只比较偏移，调用者应限定在同一清单内。
    bool operator==(const obj_iterator& rhs) const {
      return (ofs == rhs.ofs);
    }
    // 与末端比较时无需比较缓存的物理位置。
    bool operator!=(const obj_iterator& rhs) const {
      return (ofs != rhs.ofs);
    }
    // 借用当前地址，推进前应完成对该位置的使用。
    const rgw_obj_select& get_location() {
      return location;
    }

    /* where current part starts */
    // 供分段摘要校验按起点合并同段条带。
    uint64_t get_part_ofs() const {
      return part_ofs;
    }

    /* start of current stripe */
    // 返回整对象坐标中的条带起点。
    uint64_t get_stripe_ofs() {
      // 显式模式从当前映射键读取，不能解引用末端。
      if (manifest->explicit_objs) {
        return explicit_iter->first;
      }
      return stripe_ofs;
    }

    /* current ofs relative to start of rgw object */
    // 读取遍历位置，显式定位可能已对齐到范围起点。
    uint64_t get_ofs() const {
      return ofs;
    }

    // 获取当前规则的命名覆盖值。
    const std::string& get_cur_override_prefix() const {
      return cur_override_prefix;
    }

    // 分段查找用此编号判断命中或越过。
    int get_cur_part_id() const {
      return cur_part_id;
    }

    /* stripe number */
    // 取得用于生成对象名的条带序号。
    int get_cur_stripe() const {
      return cur_stripe;
    }

    /* current stripe size */
    // 读取当前条带的数据范围长度。
    uint64_t get_stripe_size() {
      // 显式条目以保存的长度为准。
      if (manifest->explicit_objs) {
        return explicit_iter->second.size;
      }
      return stripe_size;
    }

    /* offset where data starts within current stripe */
    // 返回数据在底层对象内的起点，区别于整对象偏移。
    uint64_t location_ofs() {
      // 显式范围可从承载对象中部开始。
      if (manifest->explicit_objs) {
        return explicit_iter->second.loc_ofs;
      }
      return 0; /* all stripes start at zero offset */
    }

    // 根据当前游标重算对象及放置位置。
    void update_location();

    void dump(Formatter *f) const;
  }; // class obj_iterator

  // 构造首条带游标。
  obj_iterator obj_begin(const DoutPrefixProvider *dpp) const { return obj_iterator{dpp, this}; }
  // 以总字节数构造排他末端。
  obj_iterator obj_end(const DoutPrefixProvider *dpp) const { return obj_iterator{dpp, this, obj_size}; }
  // 超过对象长度的查找统一截到末端。
  obj_iterator obj_find(const DoutPrefixProvider *dpp, uint64_t ofs) const {
    return obj_iterator{dpp, this, std::min(ofs, obj_size)};
  }
  // return an iterator to the beginning of the given part number
  // 段号不存在或对象未分段时返回末端。
  obj_iterator obj_find_part(const DoutPrefixProvider *dpp, int part_num) const;

  /*
   * simple object generator. Using a simple single rule manifest.
   */
  // 单规则写入生成器随累计写入量推进清单。
  class generator {
    // 借用写入处理器维护的可变清单。
    RGWObjManifest *manifest;
    // 上次推进的字节偏移，用于拒绝倒退。
    uint64_t last_ofs;
    // 保留段起点状态，当前单规则推进不切换上传段。
    uint64_t cur_part_ofs;
    // 从起始规则取得的段号。
    int cur_part_id;
    // 当前写入目标在段内的条带编号。
    int cur_stripe;
    // 当前条带可接收的最大字节数。
    uint64_t cur_stripe_size;
    // 预留对象名字段，实际位置由对象选择器保存。
    std::string cur_oid;
    
    // 公共前缀实际保存在清单中，初始化使用同名局部变量。
    std::string oid_prefix;

    // 缓存写入器接下来要解析的目标。
    rgw_obj_select cur_obj;

    // 初始化时复制首条规则，推进时据此计算条带号。
    RGWObjManifestRule rule;

  public:
    // 尚未绑定布局时所有进度从零开始。
    generator() : manifest(NULL), last_ofs(0), cur_part_ofs(0), cur_part_id(0), 
		  cur_stripe(0), cur_stripe_size(0) {}
    // 绑定已有规则的清单，尾部规则指针可为空。
    int create_begin(CephContext *cct, RGWObjManifest *manifest,
                     const rgw_placement_rule& head_placement_rule,
                     const rgw_placement_rule *tail_placement_rule,
                     const rgw_bucket& bucket,
                     const rgw_obj& obj);

    // 接收单调不减的累计字节数，最终长度也通过此接口写回。
    int create_next(uint64_t ofs);

    // 用给定区域配置解析本轮写入目标。
    rgw_raw_obj get_cur_obj(RGWZoneGroup& zonegroup, RGWZoneParams& zone_params) { return cur_obj.get_raw_obj(zonegroup, zone_params); }
    // 写入器可直接传驱动取得同一底层地址。
    rgw_raw_obj get_cur_obj(RGWRados* store) const { return cur_obj.get_raw_obj(store); }

    /* total max size of current stripe (including head obj) */
    // 返回条带总容量，不扣减已经写入的部分。
    uint64_t cur_stripe_max_size() const {
      return cur_stripe_size;
    }
  };
};
WRITE_CLASS_ENCODER(RGWObjManifest)
