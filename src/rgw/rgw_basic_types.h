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
#include <optional>
#include <fmt/format.h>

#include "include/types.h"
#include "rgw_compression_types.h"
#include "rgw_pool_types.h"
#include "rgw_acl_types.h"
#include "rgw_zone_types.h"
#include "rgw_user_types.h"
#include "rgw_bucket_types.h"
#include "rgw_obj_types.h"
#include "rgw_cksum.h"

#include "driver/rados/rgw_obj_manifest.h" // FIXME: subclass dependency

#include "common/Formatter.h"

class JSONObj;
class cls_user_bucket;

// 删除意图用不同的数值区分对象与目录。
enum RGWIntentEvent {
  DEL_OBJ = 0,
  DEL_DIR = 1,
};

/** Store error returns for output at a different point in the program */
// 请求状态暂存内部返回值和协议错误，供后续回包阶段读取。
struct rgw_err {
  // 构造时通过清理函数建立默认成功状态。
  rgw_err();
  // 恢复 HTTP 200、内部零值并清空错误码，现有消息文本不会被清除。
  void clear();
  // 仅检查 HTTP 状态是否恰为 200。
  bool is_clear() const;
  // 仅当状态在 200 到 399 之外时判错，例如 301 既不算错误也不满足 is_clear。
  bool is_err() const;
  friend std::ostream& operator<<(std::ostream& oss, const rgw_err &err);

  // 客户端看到的 HTTP 状态，可在提前结束请求时被重定向逻辑改写。
  int http_ret;
  // 供请求调用链返回的内部结果，与 HTTP 状态分开保存。
  int ret;
  // 错误响应中的协议错误名称。
  std::string err_code;
  // 提供给错误响应的说明文本，可能由具体操作补充。
  std::string message;
}; /* rgw_err */

// 封装区域标识，同时保留早期裸字符串的序列化格式。
struct rgw_zone_id {
  // 字符串内容决定区域身份，空串表示未填入标识。
  std::string id;

  // 默认构造供后续解码填充。
  rgw_zone_id() {}
  // 保留调用方原有字符串并复制标识。
  rgw_zone_id(const std::string& _id) : id(_id) {}
  // 临时字符串可直接移交给区域标识。
  rgw_zone_id(std::string&& _id) : id(std::move(_id)) {}

  // 直接写字符串，不插入额外结构版本头。
  void encode(ceph::buffer::list& bl) const {
    /* backward compatibility, not using ENCODE_{START,END} macros */
    ceph::encode(id, bl);
  }

  // 按旧布局从迭代器当前位置读取一个字符串。
  void decode(ceph::buffer::list::const_iterator& bl) {
    /* backward compatibility, not using DECODE_{START,END} macros */
    ceph::decode(id, bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_string("id", id);
  }

  static std::list<rgw_zone_id> generate_test_instances() {
    std::list<rgw_zone_id> o;
    o.emplace_back();
    o.push_back(rgw_zone_id("id"));
    return o;
  }

  // 清空后重新表示未指定区域。
  void clear() {
    id.clear();
  }

  // 允许与配置提供的原始标识直接比较。
  bool operator==(const std::string& _id) const {
    return (id == _id);
  }
  // 两个区域按标识原文比较，不比较其他区域属性。
  bool operator==(const rgw_zone_id& zid) const {
    return (id == zid.id);
  }
  // 区域标识的大小写差异也视为不同。
  bool operator!=(const rgw_zone_id& zid) const {
    return (id != zid.id);
  }
  // 有序容器使用字符串自身的字典序。
  bool operator<(const rgw_zone_id& zid) const {
    return (id < zid.id);
  }
  // 反向比较仍按相同的标识字符串排序。
  bool operator>(const rgw_zone_id& zid) const {
    return (id > zid.id);
  }

  // 仅判定是否缺少标识，不检查对应区域是否存在。
  bool empty() const {
    return id.empty();
  }
};
// 让通用编码调用转发到兼容旧格式的成员实现。
WRITE_CLASS_ENCODER(rgw_zone_id)

inline std::ostream& operator<<(std::ostream& os, const rgw_zone_id& zid) {
  os << zid.id;
  return os;
}

struct obj_version;
struct rgw_placement_rule;
struct RGWAccessKey;
class RGWUserCaps;

// 为对象版本提供独立的 JSON 字段编码入口。
extern void encode_json(const char *name, const obj_version& v, Formatter *f);
// 用户能力集按其专用格式输出。
extern void encode_json(const char *name, const RGWUserCaps& val, Formatter *f);
// 池标识使用网关的池名称表示。
extern void encode_json(const char *name, const rgw_pool& pool, Formatter *f);
// 放置规则通过专用重载写入 JSON。
extern void encode_json(const char *name, const rgw_placement_rule& r, Formatter *f);
// 区域标识在 JSON 中直接表示为字符串。
extern void encode_json_impl(const char *name, const rgw_zone_id& zid, ceph::Formatter *f);
// 该入口显式选择访问密钥的明文表示。
extern void encode_json_plain(const char *name, const RGWAccessKey& val, Formatter *f);

// 从 JSON 恢复对象版本供后续版本比较。
extern void decode_json_obj(obj_version& v, JSONObj *obj);
// 区域字段按字符串读取，保持与写出格式一致。
extern void decode_json_obj(rgw_zone_id& zid, JSONObj *obj);
// 把池名称字段还原为池标识。
extern void decode_json_obj(rgw_pool& pool, JSONObj *obj);
// 从序列化字段恢复放置规则。
extern void decode_json_obj(rgw_placement_rule& v, JSONObj *obj);

// Represents an identity. This is more wide-ranging than a
// 'User'. Its purposes is to be matched against by an
// IdentityApplier. The internal representation will doubtless change as
// more types are added. We may want to expose the type enum and make
// the member public so people can switch/case on it.

namespace rgw {
namespace auth {
// 策略中的主体描述交给请求身份逐项匹配，本身不证明调用者身份。
class Principal {
  // 区分账户、用户、角色、会话、身份提供方、服务和任意主体。
  enum types { User, Role, Account, Wildcard, OidcProvider, AssumedRole, Service };
  // 标签决定匹配时应使用哪组字段。
  types t;
  // 借用用户结构的租户段保存账户，标识段保存用户、角色或会话名称。
  rgw_user u;
  // 联合身份提供方另存地址，避免与用户标识混用。
  std::string idp_url;
  // 服务主体通过独立的服务标识参与匹配。
  std::string service_id;

  // 仅设置类型，供通配和随后填入名称的服务主体使用。
  explicit Principal(types t)
    : t(t) {}

  // 将账户与对应类型的名称一起放入用户结构。
  Principal(types t, std::string&& n, std::string i)
    : t(t), u(std::move(n), std::move(i)) {}

  // 提供方保留账户与地址，用户标识段留空。
  Principal(std::string&& account, std::string&& idp_url)
    : t(OidcProvider), u(std::move(account), {}), idp_url(std::move(idp_url)) {}

public:

  // 为策略中的单独星号生成任意主体。
  static Principal wildcard() {
    return Principal(Wildcard);
  }

  // 用账户及用户名构造用户匹配项。
  static Principal user(std::string&& t, std::string&& u) {
    return Principal(User, std::move(t), std::move(u));
  }

  // 角色主体标识角色本身，与扮演角色后的会话分开。
  static Principal role(std::string&& t, std::string&& u) {
    return Principal(Role, std::move(t), std::move(u));
  }

  // 账户级匹配不限定具体用户，标识段为空。
  static Principal account(std::string&& t) {
    return Principal(Account, std::move(t), {});
  }

  // 将联合身份来源和所属账户一起交给身份匹配逻辑。
  static Principal oidc_provider(std::string&& account, std::string&& idp_url) {
    return Principal(std::move(account), std::move(idp_url));
  }

  // 保留策略给出的角色会话标识。
  static Principal assumed_role(std::string&& t, std::string&& u) {
    return Principal(AssumedRole, std::move(t), std::move(u));
  }

  // 服务主体单独填入服务名，不借用用户字段。
  static Principal service(std::string&& s) {
    auto p = Principal(Service);
    // 移交服务字符串，后续匹配通过服务访问器读取。
    p.service_id = std::move(s);
    return p;
  }

  // 通配标签允许匹配方跳过具体名称比较。
  bool is_wildcard() const {
    return t == Wildcard;
  }

  // 只有用户标签才按用户名解释标识段。
  bool is_user() const {
    return t == User;
  }

  // 普通角色不包括已扮演角色的会话。
  bool is_role() const {
    return t == Role;
  }

  // 识别仅要求账户范围的主体。
  bool is_account() const {
    return t == Account;
  }

  // 提供方主体需要读取专用地址字段。
  bool is_oidc_provider() const {
    return t == OidcProvider;
  }

  // 会话标签要求按角色会话解释名称。
  bool is_assumed_role() const {
    return t == AssumedRole;
  }

  // 服务匹配使用服务名而非账户内的用户标识。
  bool is_service() const {
    return t == Service;
  }

  // 返回借用主体内部存储的账户视图。
  std::string_view get_account() const {
    return u.tenant;
  }

  // 直接暴露标识段，调用方按标签解释内容。
  std::string_view get_id() const {
    return u.id;
  }

  // 联合身份匹配使用保存的提供方地址。
  std::string_view get_idp_url() const {
    return idp_url;
  }

  // 会话名称复用用户结构的标识段。
  std::string_view get_role_session() const {
    return u.id;
  }

  // 角色名称同样取自标识段，类型由角色标签区分。
  std::string_view get_role() const {
    return u.id;
  }

  // 返回服务专用字段的视图，不复制字符串。
  std::string_view get_service() const {
    return service_id;
  }

  // 相等判断未比较服务名，仅服务名不同的两个主体会判为相等。
  bool operator ==(const Principal& o) const {
    return (t == o.t) && (u == o.u) && (idp_url == o.idp_url);
  }

  // 排序也未纳入服务名，有序集合无法仅凭它区分两个服务主体。
  bool operator <(const Principal& o) const {
    // 先按类型分组，再比较账户和标识。
    if (t != o.t) return t < o.t;
    if (u != o.u) return u < o.u;
    // 前两项相同时由提供方地址决定先后。
    return idp_url < o.idp_url;
  }
};

std::ostream& operator <<(std::ostream& m, const Principal& p);
}
}

class JSONObj;

// 用户字段按单个复合标识读取。
void decode_json_obj(rgw_user& val, JSONObj *obj);
// JSON 使用用户类型的统一字符串表示。
void encode_json(const char *name, const rgw_user& val, ceph::Formatter *f);
// XML 复用同一用户标识格式。
void encode_xml(const char *name, const rgw_user& val, ceph::Formatter *f);

inline std::ostream& operator<<(std::ostream& out, const rgw_user &u) {
  std::string s;
  u.to_str(s);
  return out << s;
}

// 保存一次分段上传的元数据，供合并分段和清理旧对象使用。
struct RGWUploadPartInfo {
  // 上传请求指定的分段编号，区别于对象内字节偏移。
  uint32_t num;
  // 记录写入端报告的实际分段字节数。
  uint64_t size;
  // 单独记录用于统计的字节数，压缩后可与实际大小不同。
  uint64_t accounted_size{0};
  // 完成上传时用于核对客户端提交的分段标签。
  std::string etag;
  // 保存写入该段元数据时的实时时间戳。
  ceph::real_time modified;
  // 描述该分段对应的底层对象布局。
  RGWObjManifest manifest;
  // 保存压缩方式和块映射，供合并时还原压缩布局。
  RGWCompressionInfo cs_info;
  // 可选校验和独立于分段标签，旧记录可能没有此字段。
  std::optional<rgw::cksum::Cksum> cksum;
  // 每次上传分段的盐值随布局保存，供后续加密数据处理使用。
  std::string crypt_salt;  // per-UploadPart GCM salt (non-secret HMAC input)

  // Previous part obj prefixes. Recorded here for later cleanup.
  // 同一编号改写后保留旧对象前缀，便于之后逐一清理。
  std::set<std::string> past_prefixes; 

  // 未填充的分段编号和实际大小从零开始。
  RGWUploadPartInfo() : num(0), size(0) {}

  // 以固定顺序写出元数据，新增字段追加在旧版字段之后。
  void encode(bufferlist& bl) const {
    // 写入第七版结构头，声明兼容版本为二。
    ENCODE_START(7, 2, bl);
    // 首先保存分段编号、实际字节数、标签和修改时间。
    encode(num, bl);
    encode(size, bl);
    encode(etag, bl);
    encode(modified, bl);
    // 布局之后紧跟压缩信息和独立的统计大小。
    encode(manifest, bl);
    encode(cs_info, bl);
    encode(accounted_size, bl);
    // 末尾依版本演进顺序写入旧前缀、校验和与盐值。
    encode(past_prefixes, bl);
    encode(cksum, bl);
    encode(crypt_salt, bl);
    ENCODE_FINISH(bl);
  }
  // 按记录版本逐段恢复，兼容没有后续扩展字段的旧分段。
  void decode(bufferlist::const_iterator& bl) {
    // 使用兼容旧版长度布局的解码入口。
    DECODE_START_LEGACY_COMPAT_LEN(7, 2, 2, bl);
    // 先按编码顺序取出各版本共有的基础字段。
    decode(num, bl);
    decode(size, bl);
    decode(etag, bl);
    decode(modified, bl);
    // 第三版起记录底层对象布局。
    if (struct_v >= 3)
      decode(manifest, bl);
    // 第四版起压缩信息和统计大小成对出现。
    if (struct_v >= 4) {
      decode(cs_info, bl);
      decode(accounted_size, bl);
    } else {
      // 旧记录没有独立统计值，沿用实际字节数。
      accounted_size = size;
    }
    // 第五版起可找回待清理的旧前缀。
    if (struct_v >= 5) {
      decode(past_prefixes, bl);
    }
    // 第六版起读取可选校验和，字段存在仍可能未设置值。
    if (struct_v >= 6) {
      decode(cksum, bl);
    }
    // 第七版起才消费分段盐值，旧版分支不会覆盖此成员。
    if (struct_v >= 7) {
      decode(crypt_salt, bl);
    }
    // 完成当前结构的边界处理，让迭代器指向后续数据。
    DECODE_FINISH(bl);
  }
  void dump(Formatter *f) const;
  static std::list<RGWUploadPartInfo> generate_test_instances();
};
// 为分段元数据接入通用二进制编解码接口。
WRITE_CLASS_ENCODER(RGWUploadPartInfo)
