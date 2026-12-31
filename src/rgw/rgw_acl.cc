// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <string.h>

#include <iostream>
#include <map>

#include "include/function2.hpp"
#include "include/types.h"

#include "common/Formatter.h"

#include "rgw_acl.h"
#include "rgw_acl_s3.h"
#include "rgw_auth.h"

#define dout_subsys ceph_subsys_rgw

using namespace std;

// 权限相等要求所有标志位一致。
bool operator==(const ACLPermission& lhs, const ACLPermission& rhs) {
  return lhs.flags == rhs.flags;
}
// 复用整个位图的比较来判断权限差异。
bool operator!=(const ACLPermission& lhs, const ACLPermission& rhs) {
  return !(lhs == rhs);
}

// 比较持久化的主体类型编号。
bool operator==(const ACLGranteeType& lhs, const ACLGranteeType& rhs) {
  return lhs.type == rhs.type;
}
// 类型不同就不能按同一种主体解释。
bool operator!=(const ACLGranteeType& lhs, const ACLGranteeType& rhs) {
  return lhs.type != rhs.type;
}

// 授权项同时比较主体内容和权限。
bool operator==(const ACLGrant& lhs, const ACLGrant& rhs) {
  return lhs.grantee == rhs.grantee && lhs.permission == rhs.permission;
}
// 主体或权限任一变化都构成不同授权。
bool operator!=(const ACLGrant& lhs, const ACLGrant& rhs) {
  return !(lhs == rhs);
}

// 同一来源模式还须区分允许项和零权限排除项。
bool operator==(const ACLReferer& lhs, const ACLReferer& rhs) {
  return lhs.url_spec == rhs.url_spec && lhs.perm == rhs.perm;
}
// 模式或替换权限不同都会改变规则。
bool operator!=(const ACLReferer& lhs, const ACLReferer& rhs) {
  return !(lhs == rhs);
}

// 同时比较授权明细、聚合结果和有序来源规则，区分权限相同但明细不同的列表。
bool operator==(const RGWAccessControlList& lhs,
                const RGWAccessControlList& rhs) {
  return lhs.acl_user_map == rhs.acl_user_map
      && lhs.acl_group_map == rhs.acl_group_map
      && lhs.referer_list == rhs.referer_list
      && lhs.grant_map == rhs.grant_map;
}
// 列表任一组成部分不一致都算差异。
bool operator!=(const RGWAccessControlList& lhs,
                const RGWAccessControlList& rhs) {
  return !(lhs == rhs);
}

// 即使授权列表一致，所有者不同也会影响隐含的策略管理权限。
bool operator==(const RGWAccessControlPolicy& lhs,
                const RGWAccessControlPolicy& rhs) {
  return lhs.acl == rhs.acl && lhs.owner == rhs.owner;
}
// 复用包含所有者的完整策略比较。
bool operator!=(const RGWAccessControlPolicy& lhs,
                const RGWAccessControlPolicy& rhs) {
  return !(lhs == rhs);
}

// 将单条授权登记到鉴权用的结构，旧版解码也能据此重建查询表。
void RGWAccessControlList::register_grant(const ACLGrant& grant)
{
  // 用户和组累计权限位，来源规则则保留每条的原值。
  ACLPermission perm = grant.get_permission();

  // 规范主体按用户或账户标识聚合，显示名不参与匹配。
  if (const auto* user = grant.get_user(); user) {
    acl_user_map[to_string(user->id)] |= perm.get_permissions();
  } else if (const auto* email = grant.get_email(); email) {
    // 同一邮箱地址的多次授权在用户表中取并集。
    acl_user_map[email->address] |= perm.get_permissions();
  } else if (const auto* group = grant.get_group(); group) {
    // 按组编号累加，查询时再判断请求者属于哪些组。
    acl_group_map[group->type] |= perm.get_permissions();
  } else if (const auto* referer = grant.get_referer(); referer) {
    // 依次追加以保留后续排除规则覆盖先前匹配的能力。
    referer_list.emplace_back(referer->url_spec, perm.get_permissions());

    /* We're specially handling the Swift's .r:* as the S3 API has a similar
     * concept and thus we can have a small portion of compatibility here. */
     // 通配来源还登记到所有人组，因此没有 Referer 头也可能取得这部分权限。
     if (referer->url_spec == RGW_REFERER_WILDCARD) {
       acl_group_map[ACL_GROUP_ALL_USERS] |= perm.get_permissions();
     }
  }
}

// 同步保存可回显的授权明细和鉴权用的聚合结果。
void RGWAccessControlList::add_grant(const ACLGrant& grant)
{
  std::string id;
  // 规范主体的明细键与权限表使用同一字符串形式，便于按键删除。
  if (const auto* user = grant.get_user(); user) {
    id = to_string(user->id);
  } else if (const auto* email = grant.get_email(); email) {
    // 邮箱沿用地址，组和来源沿用初始空键。
    id = email->address;
  } // other types share the empty key in the grant multimap
  // 多值表保留重复键，合并后的位图无法还原这些独立条目。
  grant_map.emplace(id, grant);
  // 明细插入后登记一次，避免重复追加来源规则。
  register_grant(grant);
}

// 按所有者标识同时撤销明细和查询结果。
void RGWAccessControlList::remove_canon_user_grant(const rgw_owner& owner)
{
  const std::string& id = to_string(owner);
  // 多值表按键删除会移除同键的每条授权。
  grant_map.erase(id);
  // 同步清掉权限汇总，避免已删除的授权仍能命中。
  acl_user_map.erase(id);
}

// 由认证身份解释用户表的键，允许不同身份采用各自的匹配规则。
uint32_t RGWAccessControlList::get_perm(const DoutPrefixProvider* dpp, 
                                        const rgw::auth::Identity& auth_identity,
                                        const uint32_t perm_mask) const
{
  ldpp_dout(dpp, 5) << "Searching permissions for identity=" << auth_identity
                << " mask=" << perm_mask << dendl;

  // 只向策略层返回此次查询关心的位，组权限另行计算。
  return perm_mask & auth_identity.get_perms_from_aclspec(dpp, acl_user_map);
}

// 查询指定组在请求掩码内能提供的权限。
uint32_t RGWAccessControlList::get_group_perm(const DoutPrefixProvider *dpp, 
                                              ACLGroupTypeEnum group,
                                              const uint32_t perm_mask) const
{
  ldpp_dout(dpp, 5) << "Searching permissions for group=" << (int)group
                << " mask=" << perm_mask << dendl;

  // 按组编号只读查找，不为缺失组创建条目。
  const auto iter = acl_group_map.find((uint32_t)group);
  // 命中后仅返回组授权与请求的交集。
  if (iter != acl_group_map.end()) {
    ldpp_dout(dpp, 5) << "Found permission: " << iter->second << dendl;
    return iter->second & perm_mask;
  }
  ldpp_dout(dpp, 5) << "Permissions for group not found" << dendl;
  // 未配置的组不补充任何权限。
  return 0;
}

// 按登记顺序用来源规则替换已有权限。
uint32_t RGWAccessControlList::get_referer_perm(const DoutPrefixProvider *dpp,
                                                const uint32_t current_perm,
                                                const std::string http_referer,
                                                const uint32_t perm_mask) const
{
  ldpp_dout(dpp, 5) << "Searching permissions for referer=" << http_referer
                << " mask=" << perm_mask << dendl;

  /* This function is basically a transformation from current perm to
   * a new one that takes into consideration the Swift's HTTP referer-
   * based ACLs. We need to go through all items to respect negative
   * grants. */
  // 所有规则都未命中时沿用进入本阶段的权限。
  uint32_t referer_perm = current_perm;
  // 命中后继续扫描，最后一条匹配规则生效。
  for (const auto& r : referer_list) {
    if (r.is_match(http_referer)) {
       // 直接赋值使零权限规则也能清除先前结果。
       referer_perm = r.perm;
    }
  }

  ldpp_dout(dpp, 5) << "Found referer permission=" << referer_perm << dendl;
  // 替换规则可能携带额外权限，返回前再次限定范围。
  return referer_perm & perm_mask;
}

// 依次检查身份、所有者、公共组和请求来源。
uint32_t RGWAccessControlPolicy::get_perm(const DoutPrefixProvider* dpp,
                                          const rgw::auth::Identity& auth_identity,
                                          const uint32_t perm_mask,
                                          const char * const http_referer,
                                          bool ignore_public_acls) const
{
  ldpp_dout(dpp, 20) << "-- Getting permissions begin with perm_mask=" << perm_mask
                 << dendl;

  // 先取得身份直接匹配的权限作为起点。
  uint32_t perm = acl.get_perm(dpp, auth_identity, perm_mask);

  // 所有者隐含的只有读写访问策略两位，对象正文权限仍需另有依据。
  if (auth_identity.is_owner_of(owner.id)) {
    perm |= perm_mask & (RGW_PERM_READ_ACP | RGW_PERM_WRITE_ACP);
  }

  // 直接授权覆盖整个查询掩码时，后续来源规则也不会执行。
  if (perm == perm_mask) {
    return perm;
  }

  /* should we continue looking up? */
  // 忽略公共授权时跳过两个组，下面的来源判断仍独立执行。
  if (!ignore_public_acls && ((perm & perm_mask) != perm_mask)) {
    // 所有人组包含匿名请求。
    perm |= acl.get_group_perm(dpp, ACL_GROUP_ALL_USERS, perm_mask);

    // 排除匿名身份后再叠加认证用户组权限。
    if (false == auth_identity.is_owner_of(rgw_user(RGW_USER_ANON_ID))) {
      /* this is not the anonymous user */
      perm |= acl.get_group_perm(dpp, ACL_GROUP_AUTHENTICATED_USERS, perm_mask);
    }
  }

  /* Should we continue looking up even deeper? */
  // 只有提供来源且仍缺查询位时才允许来源规则改写结果。
  if (nullptr != http_referer && (perm & perm_mask) != perm_mask) {
    // 接收替换后的整体结果，与原值取并集会抵消排除规则。
    perm = acl.get_referer_perm(dpp, perm, http_referer, perm_mask);
  }

  ldpp_dout(dpp, 5) << "-- Getting permissions done for identity=" << auth_identity
                << ", owner=" << owner.id
                << ", perm=" << perm << dendl;

  return perm;
}

// 将 Swift 容器授权映射成通用操作位，再检查请求是否全部获准。
bool RGWAccessControlPolicy::verify_permission(const DoutPrefixProvider* dpp,
                                               const rgw::auth::Identity& auth_identity,
                                               const uint32_t user_perm_mask,
                                               const uint32_t perm,
                                               const char * const http_referer,
                                               bool ignore_public_acls) const
{
  // 扩大查询范围以便同时找到普通权限和能折算的两种对象权限。
  uint32_t test_perm = perm | RGW_PERM_READ_OBJS | RGW_PERM_WRITE_OBJS;

  // 提前返回条件针对扩大的查询掩码，已有请求位时也可能检查来源。
  uint32_t policy_perm = get_perm(dpp, auth_identity, test_perm, http_referer, ignore_public_acls);

  /* the swift WRITE_OBJS perm is equivalent to the WRITE obj, just
     convert those bits. Note that these bits will only be set on
     buckets, so the swift READ permission on bucket will allow listing
     the bucket content */
  // 容器对象写位同时满足通用写入和修改访问策略的检查。
  if (policy_perm & RGW_PERM_WRITE_OBJS) {
    policy_perm |= (RGW_PERM_WRITE | RGW_PERM_WRITE_ACP);
  }
  // 容器对象读位同时补上读取和查看访问策略的权限。
  if (policy_perm & RGW_PERM_READ_OBJS) {
    policy_perm |= (RGW_PERM_READ | RGW_PERM_READ_ACP);
  }
   
  // 映射后仍受调用方权限上限约束，不能借转换扩大请求范围。
  uint32_t acl_perm = policy_perm & perm & user_perm_mask;

  ldpp_dout(dpp, 10) << " identity=" << auth_identity
                 << " requested perm (type)=" << perm
                 << ", policy perm=" << policy_perm
                 << ", user_perm_mask=" << user_perm_mask
                 << ", acl perm=" << acl_perm << dendl;

  // 组合请求缺少任意一位都会失败。
  return (perm == acl_perm);
}


// 检查两个公共组是否具有通用完全控制掩码中的任一有效权限。
bool RGWAccessControlPolicy::is_public(const DoutPrefixProvider *dpp) const
{

  static constexpr auto public_groups = {ACL_GROUP_ALL_USERS,
					 ACL_GROUP_AUTHENTICATED_USERS};
  // 任一组符合即停止，单独的 Swift 对象位不在这里的查询范围内。
  return std::any_of(public_groups.begin(), public_groups.end(),
                         [&, dpp](ACLGroupTypeEnum g) {
                           auto p = acl.get_group_perm(dpp, g, RGW_PERM_FULL_CONTROL);
                           return (p != RGW_PERM_NONE) && (p != RGW_PERM_INVALID);
                         }
                         );

}

// 判空只看当前标识类型的值，显示名不参与。
bool ACLOwner::empty() const
{
  return std::visit(fu2::overload(
      [] (const rgw_user& uid) { return uid.empty(); },
      [] (const rgw_account_id& aid) { return aid.empty(); }
      ), id);
}

list<ACLPermission> ACLPermission::generate_test_instances()
{
  list<ACLPermission> o;
  ACLPermission p;
  p.set_permissions(RGW_PERM_WRITE_ACP);
  o.push_back(std::move(p));
  o.emplace_back();
  return o;
}

void ACLPermission::dump(Formatter *f) const
{
  f->dump_int("flags", flags);
}

void ACLGranteeType::dump(Formatter *f) const
{
  f->dump_unsigned("type", type);
}

void ACLGrant::dump(Formatter *f) const
{
  f->open_object_section("type");
  get_type().dump(f);
  f->close_section();

  struct dump_visitor {
    Formatter* f;

    void operator()(const ACLGranteeCanonicalUser& user) {
      encode_json("id", user.id, f);
      encode_json("name", user.name, f);
    }
    void operator()(const ACLGranteeEmailUser& email) {
      encode_json("email", email.address, f);
    }
    void operator()(const ACLGranteeGroup& group) {
      encode_json("group", static_cast<int>(group.type), f);
    }
    void operator()(const ACLGranteeUnknown&) {}
    void operator()(const ACLGranteeReferer& r) {
      encode_json("url_spec", r.url_spec, f);
    }
  };
  std::visit(dump_visitor{f}, grantee);

  encode_json("permission", permission, f);
}

list<ACLGrant> ACLGrant::generate_test_instances()
{
  list<ACLGrant> o;
  ACLGrant g1;
  g1.set_canon(rgw_user{"rgw"}, "Mr. RGW", RGW_PERM_READ);
  o.push_back(std::move(g1));

  ACLGrant g2;
  g1.set_group(ACL_GROUP_AUTHENTICATED_USERS, RGW_PERM_WRITE);
  o.push_back(std::move(g2));

  o.emplace_back();
  return o;
}

list<ACLGranteeType> ACLGranteeType::generate_test_instances()
{
  list<ACLGranteeType> o;
  o.push_back(ACLGranteeType(ACL_TYPE_CANON_USER));
  o.emplace_back();
  return o;
}

list<RGWAccessControlList> RGWAccessControlList::generate_test_instances()
{
  list<RGWAccessControlList> o;
  RGWAccessControlList acl;
  list<ACLGrant> grants = ACLGrant::generate_test_instances();
  for (ACLGrant& grant : grants) {
    acl.add_grant(grant);
  }
  o.push_back(std::move(acl));
  o.emplace_back();
  return o;
}

list<ACLOwner> ACLOwner::generate_test_instances()
{
  list<ACLOwner> o;
  ACLOwner owner;
  owner.id = "rgw";
  owner.display_name = "Mr. RGW";
  o.push_back(std::move(owner));
  o.emplace_back();
  return o;
}

list<RGWAccessControlPolicy> RGWAccessControlPolicy::generate_test_instances()
{
  list<RGWAccessControlPolicy> o;
  list<RGWAccessControlList> acl_list = RGWAccessControlList::generate_test_instances();
  for (auto& acl : acl_list) {
    RGWAccessControlPolicy p;
    p.acl = acl;

    p.owner.id = rgw_user{"rgw"};
    p.owner.display_name = "radosgw";

    o.push_back(std::move(p));
  }

  o.emplace_back();

  return o;
}

void RGWAccessControlList::dump(Formatter *f) const
{
  map<string, int>::const_iterator acl_user_iter = acl_user_map.begin();
  f->open_array_section("acl_user_map");
  for (; acl_user_iter != acl_user_map.end(); ++acl_user_iter) {
    f->open_object_section("entry");
    f->dump_string("user", acl_user_iter->first);
    f->dump_int("acl", acl_user_iter->second);
    f->close_section();
  }
  f->close_section();

  map<uint32_t, int>::const_iterator acl_group_iter = acl_group_map.begin();
  f->open_array_section("acl_group_map");
  for (; acl_group_iter != acl_group_map.end(); ++acl_group_iter) {
    f->open_object_section("entry");
    f->dump_unsigned("group", acl_group_iter->first);
    f->dump_int("acl", acl_group_iter->second);
    f->close_section();
  }
  f->close_section();

  multimap<string, ACLGrant>::const_iterator giter = grant_map.begin();
  f->open_array_section("grant_map");
  for (; giter != grant_map.end(); ++giter) {
    f->open_object_section("entry");
    f->dump_string("id", giter->first);
    f->open_object_section("grant");
    giter->second.dump(f);
    f->close_section();
    f->close_section();
  }
  f->close_section();
}

void ACLOwner::dump(Formatter *f) const
{
  encode_json("id", to_string(id), f);
  encode_json("display_name", display_name, f);
}

// 从外部字段恢复所有者，与二进制解码共用标识解析规则。
void ACLOwner::decode_json(JSONObj *obj) {
  string id_str;
  JSONDecoder::decode_json("id", id_str, obj);
  // 解析字符串以区分用户和账户，显示名单独读取。
  id = parse_owner(id_str);
  JSONDecoder::decode_json("display_name", display_name, obj);
}

void RGWAccessControlPolicy::dump(Formatter *f) const
{
  encode_json("acl", acl, f);
  encode_json("owner", owner, f);
}

// 兼容使用 S3 组地址的调用者，沿用统一的地址到组编号映射。
ACLGroupTypeEnum ACLGrant::uri_to_group(std::string_view uri)
{
  // this is required for backward compatibility
  return rgw::s3::acl_uri_to_group(uri);
}

