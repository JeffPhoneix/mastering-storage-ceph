// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <map>
#include <string>
#include <string_view>
#include <variant>
#include <include/types.h>

#include <boost/optional.hpp>
#include <boost/algorithm/string/predicate.hpp>

#include "common/debug.h"

#include "rgw_basic_types.h" //includes rgw_acl_types.h

// acl grantee types
// 规范主体既可指用户，也可指账户。
struct ACLGranteeCanonicalUser {
  // 标识转成字符串后用作授权查询键。
  rgw_owner id;
  // 显示名随明细编码，改名不会改变查询键。
  std::string name;

  // 明细比较同时考虑标识与显示名。
  friend auto operator<=>(const ACLGranteeCanonicalUser&,
                          const ACLGranteeCanonicalUser&) = default;
};
// 邮箱主体保留授权时提供的地址。
struct ACLGranteeEmailUser {
  // 地址本身就是用户权限表的键。
  std::string address;

  // 按完整地址比较邮箱主体。
  friend auto operator<=>(const ACLGranteeEmailUser&,
                          const ACLGranteeEmailUser&) = default;
};
// 组授权由请求身份所属的预定义组决定。
struct ACLGranteeGroup {
  // 默认占位值不代表所有人组。
  ACLGroupTypeEnum type = ACL_GROUP_NONE;

  // 组编号决定两个组主体是否相同。
  friend auto operator<=>(const ACLGranteeGroup&,
                          const ACLGranteeGroup&) = default;
};
// 无法识别的类型用空主体承接，登记时不会获得查询项。
struct ACLGranteeUnknown {
  // 未知主体没有可进一步区分的载荷。
  friend auto operator<=>(const ACLGranteeUnknown&,
                          const ACLGranteeUnknown&) = default;
};
// Swift 可按请求来源主机授予容器读取权限。
struct ACLGranteeReferer {
  // 记录规范化后的主机名、点开头的后缀或通配符。
  std::string url_spec;

  // 模式逐字比较，实际主机匹配另行执行。
  friend auto operator<=>(const ACLGranteeReferer&,
                          const ACLGranteeReferer&) = default;
};

// 每条明细只选择一种授权主体，并保存该条自己的权限。
class ACLGrant
{
protected:
  // acl grantee variant, where variant index matches ACLGranteeTypeEnum
  // 类型编号直接取自变体下标，调整顺序会改变编码含义。
  using ACLGrantee = std::variant<
    ACLGranteeCanonicalUser,
    ACLGranteeEmailUser,
    ACLGranteeGroup,
    ACLGranteeUnknown,
    ACLGranteeReferer>;

  // 当前分支拥有主体数据，切换分支会使原分支指针失效。
  ACLGrantee grantee;
  // 权限与主体分开编码，零值也可表示来源排除项。
  ACLPermission permission;

public:
  // 按变体下标生成写入授权记录的类型标签。
  ACLGranteeType get_type() const {
    return static_cast<ACLGranteeTypeEnum>(grantee.index());
  }
  // 返回权限副本，改动副本不会更新查询表。
  ACLPermission get_permission() const { return permission; }

  // return the user grantee, or nullptr
  // 只有规范主体才能取出所有者标识和显示名。
  const ACLGranteeCanonicalUser* get_user() const {
    return std::get_if<ACLGranteeCanonicalUser>(&grantee);
  }
  // return the email grantee, or nullptr
  // 仅邮箱分支返回指向内部地址记录的指针。
  const ACLGranteeEmailUser* get_email() const {
    return std::get_if<ACLGranteeEmailUser>(&grantee);
  }
  // return the group grantee, or nullptr
  // 组分支提供聚合所需的组编号。
  const ACLGranteeGroup* get_group() const {
    return std::get_if<ACLGranteeGroup>(&grantee);
  }
  // return the referer grantee, or nullptr
  // 来源分支提供有序匹配所需的模式。
  const ACLGranteeReferer* get_referer() const {
    return std::get_if<ACLGranteeReferer>(&grantee);
  }

  // 沿用固定字段次序，未选中的主体字段仍写入占位值。
  void encode(bufferlist& bl) const {
    ENCODE_START(5, 3, bl);
    // 先写标签，让解码端知道最终应保留哪个分支。
    ACLGranteeType type = get_type();
    encode(type, bl);

    // 用户和账户共用字符串标识槽。
    if (const ACLGranteeCanonicalUser* user = get_user(); user) {
      encode(to_string(user->id), bl);
    } else {
      encode(std::string{}, bl); // encode empty id
    }

    // 保留旧地址槽以免后续邮箱和权限错位。
    std::string uri; // always empty, v2 converted to 'ACLGroupTypeEnum g' below
    encode(uri, bl);

    // 仅邮箱主体在此槽写入实际地址。
    if (const ACLGranteeEmailUser* email = get_email(); email) {
      encode(email->address, bl);
    } else {
      encode(std::string{}, bl); // encode empty email address
    }
    // 所有主体共用这一份权限位。
    encode(permission, bl);
    // 只有规范主体携带显示名。
    if (const ACLGranteeCanonicalUser* user = get_user(); user) {
      encode(user->name, bl);
    } else {
      encode(std::string{}, bl); // encode empty name
    }

    __u32 g;
    // 将组枚举转成固定宽度的编码值。
    if (const ACLGranteeGroup* group = get_group(); group) {
      g = static_cast<__u32>(group->type);
    } else {
      // 非组主体填入无组编号。
      g = static_cast<__u32>(ACL_GROUP_NONE);
    }
    encode(g, bl);

    // 第五版在尾部追加来源模式。
    if (const ACLGranteeReferer* referer = get_referer(); referer) {
      encode(referer->url_spec, bl);
    } else {
      encode(std::string{}, bl); // encode empty referer
    }
    ENCODE_FINISH(bl);
  }
  // 先按版本读取各槽，再按类型标签构造唯一生效的主体。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START_LEGACY_COMPAT_LEN(5, 3, 3, bl);
    ACLGranteeType type;
    decode(type, bl);

    ACLGranteeCanonicalUser user;
    std::string s;
    decode(s, bl);
    // 通过统一解析器恢复用户或账户标识。
    user.id = parse_owner(s);

    std::string uri;
    // 读过历史地址占位，组类型取自后面的编号。
    decode(uri, bl);

    ACLGranteeEmailUser email;
    decode(email.address, bl);

    // 权限独立于最终选中的主体分支。
    decode(permission, bl);
    decode(user.name, bl);

    ACLGranteeGroup group;
    __u32 g;
    // 按编码宽度读组编号后再转回枚举。
    decode(g, bl);
    group.type = static_cast<ACLGroupTypeEnum>(g);

    ACLGranteeReferer referer;
    // 较早版本没有来源槽，不能消耗下一条记录。
    if (struct_v >= 5) {
      decode(referer.url_spec, bl);
    }

    // construct the grantee type
    // 只移入标签所指的载荷，其余占位字段随局部变量释放。
    switch (type) {
      case ACL_TYPE_CANON_USER:
        grantee = std::move(user);
        break;
      case ACL_TYPE_EMAIL_USER:
        grantee = std::move(email);
        break;
      case ACL_TYPE_GROUP:
        grantee = std::move(group);
        break;
      case ACL_TYPE_REFERER:
        grantee = std::move(referer);
        break;
      case ACL_TYPE_UNKNOWN:
      default:
        // 未识别编号降为未知主体，避免误用已读出的用户字段。
        grantee = ACLGranteeUnknown{};
        break;
    }
    DECODE_FINISH(bl);
  }
  void dump(Formatter *f) const;
  static std::list<ACLGrant> generate_test_instances();

  // 兼容以 URI 表达组身份的旧接口。
  static ACLGroupTypeEnum uri_to_group(std::string_view uri);

  // 整条替换规范主体和权限，累加留给列表登记阶段。
  void set_canon(const rgw_owner& id, const std::string& name, uint32_t perm) {
    grantee = ACLGranteeCanonicalUser{id, name};
    permission.set_permissions(perm);
  }
  // 将权限赋给指定的公共组。
  void set_group(ACLGroupTypeEnum group, uint32_t perm) {
    grantee = ACLGranteeGroup{group};
    permission.set_permissions(perm);
  }
  // 保存来源模式及命中后的替换值，零值表示排除。
  void set_referer(const std::string& url_spec, uint32_t perm) {
    grantee = ACLGranteeReferer{url_spec};
    permission.set_permissions(perm);
  }

  // 授权明细比较包含主体和权限两部分。
  friend bool operator==(const ACLGrant& lhs, const ACLGrant& rhs);
  // 任一部分变化即可区分两条明细。
  friend bool operator!=(const ACLGrant& lhs, const ACLGrant& rhs);
};
WRITE_CLASS_ENCODER(ACLGrant)

// 鉴权时按列表顺序执行的单条来源规则。
struct ACLReferer {
  // 模式按原有大小写与主机比较。
  std::string url_spec;
  // 命中时用该值覆盖之前的权限，零值也生效。
  uint32_t perm;

  // 默认条目没有允许位。
  ACLReferer() : perm(0) {}
  // 登记时复制模式，使规则不依赖原始授权对象的寿命。
  ACLReferer(const std::string& url_spec,
             const uint32_t perm)
    : url_spec(url_spec),
      perm(perm) {
  }

  // 先从请求来源取主机，再依次尝试通配、全名和后缀。
  bool is_match(std::string_view http_referer) const {
    const auto http_host = get_http_host(http_referer);
    // 主机解析失败或长度不足时，即使是通配模式也不会命中。
    if (!http_host || http_host->length() < url_spec.length()) {
      return false;
    }

    // 单个星号匹配通过上述检查的任意主机。
    if ("*" == url_spec) {
      return true;
    }

    // 完整主机名按字面相等即可命中。
    if (http_host->compare(url_spec) == 0) {
      return true;
    }

    // 只有前导点允许后缀匹配，例如 .example.org 可匹配 a.example.org。
    if ('.' == url_spec[0]) {
      /* Wildcard support: a referer matches the spec when its last char are
       * perfectly equal to spec. */
      return boost::algorithm::ends_with(http_host.value(), url_spec);
    }

    // 普通主机名不能仅凭后缀相同获得权限。
    return false;
  }

  // 将模式和替换值一起保存，便于按序恢复来源列表。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(url_spec, bl);
    encode(perm, bl);
    ENCODE_FINISH(bl);
  }
  // 按相同顺序解出模式及权限，包括零值排除项。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START_LEGACY_COMPAT_LEN(1, 1, 1, bl);
    decode(url_spec, bl);
    decode(perm, bl);
    DECODE_FINISH(bl);
  }
  void dump(Formatter *f) const;

  // 比较规则必须同时核对模式及生效权限。
  friend bool operator==(const ACLReferer& lhs, const ACLReferer& rhs);
  // 即使主机模式一致，允许与排除也属于不同规则。
  friend bool operator!=(const ACLReferer& lhs, const ACLReferer& rhs);

private:
  // 返回借用原地址存储的主机视图，仅用于当前匹配。
  boost::optional<std::string_view> get_http_host(const std::string_view url) const {
    size_t pos = url.find("://");
    // 排除缺失协议分隔符、分隔符位于首尾或以用户分隔符结尾的地址。
    if (pos == std::string_view::npos || boost::algorithm::starts_with(url, "://") ||
        boost::algorithm::ends_with(url, "://") || boost::algorithm::ends_with(url, "@")) {
      return boost::none;
    }
    // 跳过协议部分，从剩余文本中寻找用户信息分隔符。
    std::string_view url_sub = url.substr(pos + strlen("://"));
    pos = url_sub.find('@');
    // 有分隔符时从其后开始截取主机。
    if (pos != std::string_view::npos) {
      url_sub = url_sub.substr(pos + 1);
    }
    // 在首个路径或端口分隔符前截断。
    pos = url_sub.find_first_of("/:");
    // 没有这两种分隔符时使用全部剩余文本。
    if (pos == std::string_view::npos) {
      /* no port or path exists */
      return url_sub;
    }
    return url_sub.substr(0, pos);
  }
};
WRITE_CLASS_ENCODER(ACLReferer)

namespace rgw {
namespace auth {
  class Identity;
}
}

// 同一键可以有多条授权，组和来源规则共享空键。
using ACLGrantMap = std::multimap<std::string, ACLGrant>;

// 同时维护供协议回显的明细和供鉴权读取的聚合结构。
class RGWAccessControlList
{
protected:
  /* FIXME: in the feature we should consider switching to uint32_t also
   * in data structures. */
  // 用户、账户的字符串标识或邮箱映射到累计权限。
  std::map<std::string, int> acl_user_map;
  // 按组编号保存权限并集，包含通配来源映射出的所有人权限。
  std::map<uint32_t, int> acl_group_map;
  // 来源匹配依赖登记顺序，不能按主机名去重。
  std::list<ACLReferer> referer_list;
  // 保存完整授权，供编码、合并和协议回显使用。
  ACLGrantMap grant_map;
  // register a grant in the correspoding acl_user/group_map
  // 只更新查询结构，供新增明细和旧版本重建共用。
  void register_grant(const ACLGrant& grant);
public:
  // 取得当前身份匹配到的用户权限与请求掩码的交集。
  uint32_t get_perm(const DoutPrefixProvider* dpp,
                    const rgw::auth::Identity& auth_identity,
                    uint32_t perm_mask) const;
  // 仅查指定组，成员资格由策略层判定。
  uint32_t get_group_perm(const DoutPrefixProvider *dpp, ACLGroupTypeEnum group, uint32_t perm_mask) const;
  // 未匹配时保留原权限，命中时采用最后一个匹配项并裁剪。
  uint32_t get_referer_perm(const DoutPrefixProvider *dpp, uint32_t current_perm,
                            std::string http_referer,
                            uint32_t perm_mask) const;
  // 将授权明细和已计算的查询结构一起编码。
  void encode(bufferlist& bl) const {
    ENCODE_START(4, 3, bl);
    // 标记当前写出的查询表已初始化。
    bool maps_initialized = true;
    encode(maps_initialized, bl);
    encode(acl_user_map, bl);
    encode(grant_map, bl);
    encode(acl_group_map, bl);
    // 第四版起单独保存有序来源规则。
    encode(referer_list, bl);
    ENCODE_FINISH(bl);
  }
  // 读取持久化的查询表，仅在旧格式要求时从明细重建。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START_LEGACY_COMPAT_LEN(4, 3, 3, bl);
    bool maps_initialized;
    decode(maps_initialized, bl);
    decode(acl_user_map, bl);
    decode(grant_map, bl);
    // 第二版起直接使用随记录保存的组权限。
    if (struct_v >= 2) {
      decode(acl_group_map, bl);
    } else if (!maps_initialized) {
      // 更早版本仅在未初始化标志下重放明细。
      // register everything in the grant_map
      for (const auto& [id, grant] : grant_map) {
        // 此处不能再插入明细，否则会重复登记正在遍历的授权。
        register_grant(grant);
      }
    }
    // 第四版之前没有独立的来源列表字段。
    if (struct_v >= 4) {
      decode(referer_list, bl);
    }
    DECODE_FINISH(bl);
  }
  void dump(Formatter *f) const;
  static std::list<RGWAccessControlList> generate_test_instances();

  // 以是否存在明细判空，零权限规则也占一条。
  bool empty() const { return grant_map.empty(); }

  // 同时更新明细和查询结构，新增授权应走此入口。
  void add_grant(const ACLGrant& grant);
  // 按规范标识清除所有同键授权及其权限汇总。
  void remove_canon_user_grant(const rgw_owner& user_id);

  // 直接改明细引用不会自动重建查询结构。
  ACLGrantMap& get_grant_map() { return grant_map; }
  // 只读遍历保留同键的多条原始授权。
  const ACLGrantMap& get_grant_map() const { return grant_map; }

  // 为所有者建立默认完全控制授权。
  void create_default(const rgw_owner& id, const std::string& name) {
    // 这里只清空三种查询结构，复用列表时原有明细仍在。
    acl_user_map.clear();
    acl_group_map.clear();
    referer_list.clear();

    ACLGrant grant;
    // 默认完全控制包含通用四位，不含 Swift 专用对象位。
    grant.set_canon(id, name, RGW_PERM_FULL_CONTROL);
    // 经统一入口同时登记明细和用户权限。
    add_grant(grant);
  }

  // 相等要求原始授权和各查询结构都一致。
  friend bool operator==(const RGWAccessControlList& lhs, const RGWAccessControlList& rhs);
  // 查询表差异也会使列表不等。
  friend bool operator!=(const RGWAccessControlList& lhs, const RGWAccessControlList& rhs);
};
WRITE_CLASS_ENCODER(RGWAccessControlList)

// 所有者独立于授权明细，策略可以只解出这部分。
struct ACLOwner {
  // 身份接口用该标识判断所有权。
  rgw_owner id;
  // 显示名用于回显，不决定是否为所有者。
  std::string display_name;

  // 以字符串形式保存不同种类的所有者标识及显示名。
  void encode(bufferlist& bl) const {
    ENCODE_START(3, 2, bl);
    const std::string s = to_string(id);
    encode(s, bl);
    encode(display_name, bl);
    ENCODE_FINISH(bl);
  }
  // 先还原标识类型，再读取随附名称。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START_LEGACY_COMPAT_LEN(3, 2, 2, bl);
    std::string s;
    decode(s, bl);
    id = parse_owner(s);
    decode(display_name, bl);
    DECODE_FINISH(bl);
  }
  void dump(Formatter *f) const;
  // 从 JSON 中恢复与二进制记录对应的两个字段。
  void decode_json(JSONObj *obj);
  static std::list<ACLOwner> generate_test_instances();

  // 标识为空即视为没有所有者。
  bool empty() const;

  // 完整比较还会考虑显示名。
  auto operator<=>(const ACLOwner&) const = default;
};
WRITE_CLASS_ENCODER(ACLOwner)

// 对象、桶和账户可分别使用一份包含所有者及授权列表的策略。
class RGWAccessControlPolicy
{
protected:
  // 显式授权和按来源匹配的规则由列表维护。
  RGWAccessControlList acl;
  // 所有者身份提供隐含的策略读写权限。
  ACLOwner owner;

public:
  // 返回请求范围内的权限位，空来源指针跳过来源规则。
  uint32_t get_perm(const DoutPrefixProvider* dpp,
                    const rgw::auth::Identity& auth_identity,
                    uint32_t perm_mask,
                    const char * http_referer,
                    bool ignore_public_acls=false) const;
  // 折算容器对象位后，用户掩码和策略都必须覆盖全部请求位。
  bool verify_permission(const DoutPrefixProvider* dpp,
                         const rgw::auth::Identity& auth_identity,
                         uint32_t user_perm_mask,
                         uint32_t perm,
                         const char * http_referer = nullptr,
                         bool ignore_public_acls=false) const;

  // 对象写入路径将此编码放入 RGW_ATTR_ACL，存储提交由写入器负责。
  void encode(bufferlist& bl) const {
    ENCODE_START(2, 2, bl);
    // 所有者必须在列表之前，便于只读所有者的路径跳过列表。
    encode(owner, bl);
    encode(acl, bl);
    ENCODE_FINISH(bl);
  }
  // 完整解码同时恢复所有者与授权查询结构。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START_LEGACY_COMPAT_LEN(2, 2, 2, bl);
    decode(owner, bl);
    decode(acl, bl);
    DECODE_FINISH(bl);
  }
  void dump(Formatter *f) const;
  static std::list<RGWAccessControlPolicy> generate_test_instances();
  // 只更新所有者，已有授权列表不会被此接口刷新。
  void decode_owner(bufferlist::const_iterator& bl) { // sometimes we only need that, should be faster
    DECODE_START_LEGACY_COMPAT_LEN(2, 2, 2, bl);
    decode(owner, bl);
    DECODE_FINISH(bl);
  }

  // 所有者与明细均为空才算空策略。
  bool empty() const { return acl.empty() && owner.empty(); }

  // 单独替换所有者不会重写已有授权。
  void set_owner(const ACLOwner& o) { owner = o; }
  // 只读访问策略中保存的所有者。
  const ACLOwner& get_owner() const { return owner; }
  // 返回可修改的所有者记录，调用方负责与明细协调。
  ACLOwner& get_owner() { return owner; }

  // Swift 对象上传用请求所有者建立新对象的默认策略。
  void create_default(const rgw_owner& id, const std::string& name) {
    // 先登记完全控制，再把同一标识和名称记入策略头。
    acl.create_default(id, name);
    owner.id = id;
    owner.display_name = name;
  }
  // 提供可更新的列表，以便协议解析器继续追加授权。
  RGWAccessControlList& get_acl() {
    return acl;
  }
  // 只读访问列表，供协议回显或合并旧策略时遍历。
  const RGWAccessControlList& get_acl() const {
    return acl;
  }

  // 按公共组在通用权限范围内的授权判断公开性。
  bool is_public(const DoutPrefixProvider *dpp) const;

  // 策略相等要求所有者和授权列表均一致。
  friend bool operator==(const RGWAccessControlPolicy& lhs, const RGWAccessControlPolicy& rhs);
  // 同一列表归属不同所有者时策略也不同。
  friend bool operator!=(const RGWAccessControlPolicy& lhs, const RGWAccessControlPolicy& rhs);
};
WRITE_CLASS_ENCODER(RGWAccessControlPolicy)
