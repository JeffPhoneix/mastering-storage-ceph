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
#include <list>
#include <fmt/format.h>

#include "include/types.h"
#include "common/Formatter.h"

// 零值不授予任何位，Swift 也用它表达来源排除规则。
#define RGW_PERM_NONE            0x00
// 通用读取位可用于读对象或列举桶，取决于被检查的资源。
#define RGW_PERM_READ            0x01
// 目标桶上的写位用于判定对象上传等写请求。
#define RGW_PERM_WRITE           0x02
// 允许读取资源的访问控制策略。
#define RGW_PERM_READ_ACP        0x04
// 允许修改资源的访问控制策略。
#define RGW_PERM_WRITE_ACP       0x08
// Swift 容器授权用独立位表达对其中对象的读取权限。
#define RGW_PERM_READ_OBJS       0x10
// 校验时可把容器对象写位折算为通用写和策略写位。
#define RGW_PERM_WRITE_OBJS      0x20
// 通用完全控制只组合以下四位，不含两种容器对象位。
#define RGW_PERM_FULL_CONTROL    ( RGW_PERM_READ | RGW_PERM_WRITE | \
                                  RGW_PERM_READ_ACP | RGW_PERM_WRITE_ACP )
// S3 权限全集沿用通用完全控制的范围。
#define RGW_PERM_ALL_S3          RGW_PERM_FULL_CONTROL
// 无效标记与未授予任何权限的零值分开表示。
#define RGW_PERM_INVALID         0xFF00

// Swift 的星号来源在登记时还会映射到所有人组。
static constexpr char RGW_REFERER_WILDCARD[] = "*";

// 用户记录中的单份访问凭据，Swift 路径以完整用户名查找对应条目。
struct RGWAccessKey {
  // 标识随令牌载荷编码，用于定位对应的 Swift 用户。
  std::string id; // AccessKey
  // 本地签发和校验使用的密钥材料。
  std::string key; // SecretKey
  // 绑定的子用户名用于关联权限上限。
  std::string subuser;
  // 新记录默认启用，旧版记录可能不含此字段。
  bool active = true;
  // 记录凭据创建时刻，与临时令牌到期时刻分开保存。
  ceph::real_time create_date;

  // 空构造供后续解码逐项填充。
  RGWAccessKey() {}
  // 接管传入的标识和密钥，其他字段保留初值。
  RGWAccessKey(std::string _id, std::string _key)
    : id(std::move(_id)), key(std::move(_key)) {}

  // 先写原有凭据字段，启用标志与创建时间追加在尾部。
  void encode(bufferlist& bl) const {
    ENCODE_START(4, 2, bl);
    encode(id, bl);
    encode(key, bl);
    encode(subuser, bl);
    encode(active, bl);
    encode(create_date, bl);
    ENCODE_FINISH(bl);
  }

  // 按历史版本读取，缺少的尾部字段保留目标对象原值。
  void decode(bufferlist::const_iterator& bl) {
     DECODE_START_LEGACY_COMPAT_LEN_32(4, 2, 2, bl);
     decode(id, bl);
     decode(key, bl);
     decode(subuser, bl);
     // 第三版起才从记录中覆盖启用状态。
     if (struct_v >= 3) {
       decode(active, bl);
     }
     // 第四版起才携带创建时刻。
     if (struct_v >= 4) {
       decode(create_date, bl);
     }
     DECODE_FINISH(bl);
  }
  void dump(Formatter *f) const;
  void dump_plain(Formatter *f) const;
  void dump(Formatter *f, const std::string& user, bool swift) const;
  static std::list<RGWAccessKey> generate_test_instances();

  // 通用格式要求访问标识和密钥，缺少子用户字段时可从用户名拆出。
  void decode_json(JSONObj *obj);
  // 选择 Swift 格式后可从完整用户名恢复标识及子用户名。
  void decode_json(JSONObj *obj, bool swift);
};
WRITE_CLASS_ENCODER(RGWAccessKey)

// 子用户共享所属用户的身份数据，并单独限定可用权限。
struct RGWSubUser {
  // 本地身份用此名称在用户的子用户表中定位记录。
  std::string name;
  // 作为请求权限上限，单有资源授权不能补齐缺少的位。
  uint32_t perm_mask;

  // 未配置权限时默认不允许任何操作位。
  RGWSubUser() : perm_mask(0) {}
  // 将子用户名与权限上限作为一条记录保存。
  void encode(bufferlist& bl) const {
    ENCODE_START(2, 2, bl);
    encode(name, bl);
    encode(perm_mask, bl);
    ENCODE_FINISH(bl);
  }

  // 按旧版兼容头恢复名称和位掩码。
  void decode(bufferlist::const_iterator& bl) {
     DECODE_START_LEGACY_COMPAT_LEN_32(2, 2, 2, bl);
     decode(name, bl);
     decode(perm_mask, bl);
     DECODE_FINISH(bl);
  }
  void dump(Formatter *f) const;
  void dump(Formatter *f, const std::string& user) const;
  static std::list<RGWSubUser> generate_test_instances();

  // 从复合标识提取子用户名，并将权限文本转成位集合。
  void decode_json(JSONObj *obj);
};
WRITE_CLASS_ENCODER(RGWSubUser)

// 管理接口按能力类别授权，独立于桶和对象的访问列表。
class RGWUserCaps
{
  // 每个类别对应已授予的管理操作位集合。
  std::map<std::string, uint32_t> caps;

  // 拆出类别和权限，类别无效时返回错误。
  int get_cap(const std::string& cap, std::string& type, uint32_t *perm);
  // 将新权限并入已有类别，保留先前授予的位。
  int add_cap(const std::string& cap);
  // 清除指定权限，剩余位为零时删除该类别。
  int remove_cap(const std::string& cap);
public:
  // 将能力权限文本解析为位掩码。
  static int parse_cap_perm(const std::string& str, uint32_t *perm);
  // 逐个添加分号分隔的条目，遇错停止，之前的修改保留。
  int add_from_string(const std::string& str);
  // 依次撤销条目，已不存在的类别按成功处理。
  int remove_from_string(const std::string& str);

  // 整体保存按类别聚合的管理权限。
  void encode(bufferlist& bl) const {
     ENCODE_START(1, 1, bl);
     encode(caps, bl);
     ENCODE_FINISH(bl);
  }
  // 恢复类别到权限位的映射，供管理请求直接查询。
  void decode(bufferlist::const_iterator& bl) {
     DECODE_START(1, bl);
     decode(caps, bl);
     DECODE_FINISH(bl);
  }
  // 类别缺失或未覆盖全部请求位时返回权限错误。
  int check_cap(const std::string& cap, uint32_t perm) const;
  // 检查名称是否属于可识别的管理能力类别。
  bool is_valid_cap_type(const std::string& tp);
  void dump(Formatter *f) const;
  void dump(Formatter *f, const char *name) const;
  static std::list<RGWUserCaps> generate_test_instances();
  // 从结构化输入恢复各类别的管理权限。
  void decode_json(JSONObj *obj);
};
WRITE_CLASS_ENCODER(RGWUserCaps)

// 编码编号同时对应授权主体变体各分支的下标。
enum ACLGranteeTypeEnum {
/* numbers are encoded, should not change */
  // 规范标识可代表用户或账户。
  ACL_TYPE_CANON_USER = 0,
  // 以邮箱地址表达授权对象。
  ACL_TYPE_EMAIL_USER = 1,
  // 使用下面的组编号选择公共主体。
  ACL_TYPE_GROUP      = 2,
  // 承接无法解释的主体类型。
  ACL_TYPE_UNKNOWN    = 3,
  // 按 Swift 请求来源匹配授权。
  ACL_TYPE_REFERER    = 4,
};

// 组编号是独立于主体类型的第二层标识。
enum ACLGroupTypeEnum {
/* numbers are encoded should not change */
  // 非组授权用零值填充编码中的组字段。
  ACL_GROUP_NONE                = 0,
  // 所有人组也覆盖匿名身份。
  ACL_GROUP_ALL_USERS           = 1,
  // 只在排除匿名身份后查询认证用户组。
  ACL_GROUP_AUTHENTICATED_USERS = 2,
};

// 将单条授权的位集合封装为可独立编解码的值。
class ACLPermission
{
protected:
  // 保持历史整数存储形式，对外按无符号掩码使用。
  int flags;
public:
  // 新建权限默认没有任何允许位。
  ACLPermission() : flags(0) {}
  ~ACLPermission() {}
  // 读取整组标志供登记或权限判断使用。
  uint32_t get_permissions() const { return flags; }
  // 覆盖整个位图，按主体累加由授权列表负责。
  void set_permissions(uint32_t perm) { flags = perm; }

  // 按原有整数类型写出权限，保留组合位。
  void encode(bufferlist& bl) const {
    ENCODE_START(2, 2, bl);
    encode(flags, bl);
    ENCODE_FINISH(bl);
  }
  // 读取旧格式权限时不做协议间的位转换。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START_LEGACY_COMPAT_LEN(2, 2, 2, bl);
    decode(flags, bl);
    DECODE_FINISH(bl);
  }
  void dump(Formatter *f) const;
  static std::list<ACLPermission> generate_test_instances();

  // 比较完整位集合，区别于仅检查请求是否被包含。
  friend bool operator==(const ACLPermission& lhs, const ACLPermission& rhs);
  // 任一位不同即判为不同权限。
  friend bool operator!=(const ACLPermission& lhs, const ACLPermission& rhs);
};
WRITE_CLASS_ENCODER(ACLPermission)

// 封装授权主体标签，隔离固定宽度编码与内存枚举。
class ACLGranteeType
{
protected:
  // 持久化标签占三十二位，不能随编译器枚举宽度变化。
  __u32 type;
public:
  // 未指定标签时默认采用未知主体。
  ACLGranteeType(ACLGranteeTypeEnum t = ACL_TYPE_UNKNOWN) : type(t) {}

  // 将存储编号还原为分支选择所用的枚举。
  ACLGranteeTypeEnum get_type() const { return (ACLGranteeTypeEnum)type; }
  // 允许解码端直接按标签分派到具体主体。
  operator ACLGranteeTypeEnum() const { return get_type(); }

  // 更新编号时保持底层字段宽度。
  void set(ACLGranteeTypeEnum t) { type = t; }
  // 枚举赋值沿用同一编号转换。
  ACLGranteeType& operator=(ACLGranteeTypeEnum t) { set(t); return *this; }

  // 编码类型编号，具体主体载荷由外层授权项保存。
  void encode(bufferlist& bl) const {
    ENCODE_START(2, 2, bl);
    encode(type, bl);
    ENCODE_FINISH(bl);
  }
  // 先保留原编号，未识别标签交由授权项解码分支处理。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START_LEGACY_COMPAT_LEN(2, 2, 2, bl);
    decode(type, bl);
    DECODE_FINISH(bl);
  }
  void dump(Formatter *f) const;
  static std::list<ACLGranteeType> generate_test_instances();

  // 主体类型仅按编号比较，不涉及具体授权对象。
  friend bool operator==(const ACLGranteeType& lhs, const ACLGranteeType& rhs);
  // 不同编号对应不同的载荷解释方式。
  friend bool operator!=(const ACLGranteeType& lhs, const ACLGranteeType& rhs);
};
WRITE_CLASS_ENCODER(ACLGranteeType)
