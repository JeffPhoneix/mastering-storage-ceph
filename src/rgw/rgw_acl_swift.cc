// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <string.h>

#include <optional>
#include <vector>

#include <boost/algorithm/string/predicate.hpp>

#include "common/ceph_json.h"
#include "common/split.h"
#include "rgw_common.h"
#include "driver/rados/rgw_user.h"
#include "rgw_acl_swift.h"
#include "rgw_sal.h"

#define dout_subsys ceph_subsys_rgw


// 容器读写头分别使用独立的对象权限位，合并旧策略时可分方向判断。
#define SWIFT_PERM_READ  RGW_PERM_READ_OBJS
#define SWIFT_PERM_WRITE RGW_PERM_WRITE_OBJS
/* FIXME: do we really need separate RW? */
// 账户读写角色同时持有两个对象位。
#define SWIFT_PERM_RWRT  (SWIFT_PERM_READ | SWIFT_PERM_WRITE)
// 管理员角色以通用完全控制表示，回显时优先识别。
#define SWIFT_PERM_ADMIN RGW_PERM_FULL_CONTROL

// 所有人组在 Swift 头中以通配来源表示。
#define SWIFT_GROUP_ALL_USERS ".r:*"

using namespace std;

// 识别 Swift 接受的四种来源前缀，大小写须一致。
static bool is_referrer(const std::string& designator)
{
  return designator.compare(".r") == 0 ||
         designator.compare(".ref") == 0 ||
         designator.compare(".referer") == 0 ||
         designator.compare(".referrer") == 0;
}

// 账户授权只将指定前缀和星号组成的条目识别为公共组。
static bool uid_is_public(const string& uid)
{
  // 先排除没有来源前缀的普通用户标识。
  if (uid[0] != '.' || uid[1] != 'r')
    return false;

  // 以首个冒号划分前缀和目标。
  int pos = uid.find(':');
  if (pos < 0 || pos == (int)uid.size())
    return false;

  string sub = uid.substr(0, pos);
  string after = uid.substr(pos + 1);

  // 账户公共授权只接受完整星号，不把具体域名当作所有人。
  if (after.compare("*") != 0)
    return false;

  // 再核对前缀全名，避免误认同样以 .r 开头的标识。
  return is_referrer(sub);
}

// 将容器读头中的来源表达式规范化成可按顺序匹配的授权。
static std::optional<ACLGrant> referrer_to_grant(std::string url_spec,
                                                 const uint32_t perm)
{
  /* This function takes url_spec as non-ref std::string because of the trim
   * operation that is essential to preserve compliance with Swift. It can't
   * be easily accomplished with std::string_view. */
  try {
    bool is_negative;
    ACLGrant grant;

    // 前导减号表示排除，剥离后再清理目标两侧空白。
    if ('-' == url_spec[0]) {
      url_spec = url_spec.substr(1);
      boost::algorithm::trim(url_spec);

      is_negative = true;
    } else {
      is_negative = false;
    }

    // 单独的星号必须保留，以便登记时同步授予所有人组。
    if (url_spec != RGW_REFERER_WILDCARD) {
      // 去掉最前面的星号，使 *.example.org 以点开头的后缀保存。
      if ('*' == url_spec[0]) {
        url_spec = url_spec.substr(1);
        boost::algorithm::trim(url_spec);
      }

      // 空模式和单独的点都不能作为有效来源。
      if (url_spec.empty() || url_spec == ".") {
        return std::nullopt;
      }
    } else {
      /* Please be aware we're specially handling the .r:* in _add_grant()
       * of RGWAccessControlList as the S3 API has a similar concept, and
       * thus we can have a small portion of compatibility. */
    }

    // 排除项保留模式并将权限置零，匹配时能覆盖已有权限。
    grant.set_referer(url_spec, is_negative ? 0 : perm);
    return grant;
  // 子串截取越界与无效模式统一返回空结果。
  } catch (const std::out_of_range&) {
    return std::nullopt;
  }
}

// 由用户标识创建规范授权，加载用户仅用于补全记录信息。
static ACLGrant user_to_grant(const DoutPrefixProvider *dpp,
                              rgw::sal::Driver* driver,
                              const std::string& uid,
                              const uint32_t perm)
{
  ACLGrant grant;

  // 先取得对应的 SAL 用户句柄，再加载用户记录。
  std::unique_ptr<rgw::sal::User> user = driver->get_user(rgw_user(uid));
  // 加载失败仍按句柄中的标识授予权限，只将显示名留空。
  if (user->load_user(dpp, null_yield) < 0) {
    ldpp_dout(dpp, 10) << "grant user does not exist: " << uid << dendl;
    /* skipping silently */
    grant.set_canon(user->get_id(), std::string(), perm);
  } else {
    // 已加载的显示名随明细保存，方便其他协议回显。
    grant.set_canon(user->get_id(), user->get_display_name(), perm);
  }

  return grant;
}

// 解析单个容器授权项，区分普通用户和保留的点前缀语法。
// parse a container acl grant in 'V1' format
// https://docs.openstack.org/swift/latest/overview_acl.html#container-acls
static auto parse_grant(const DoutPrefixProvider* dpp,
                        rgw::sal::Driver* driver,
                        const std::string& uid,
                        const uint32_t perm)
  -> std::optional<ACLGrant>
{
  ldpp_dout(dpp, 20) << "trying to add grant for ACL uid=" << uid << dendl;

  /* Let's check whether the item has a separator potentially indicating
   * a special meaning (like an HTTP referral-based grant). */
  // 首个冒号只是候选分隔符，用户标识本身也可能包含冒号。
  const size_t pos = uid.find(':');
  // 不带分隔符的条目直接按用户解析。
  if (std::string::npos == pos) {
    /* No, it don't have -- we've got just a regular user identifier. */
    return user_to_grant(dpp, driver, uid, perm);
  }

  /* Yes, *potentially* an HTTP referral. */
  // 保留首个冒号之后的完整目标供来源解析。
  auto designator = uid.substr(0, pos);
  auto designatee = uid.substr(pos + 1);

  /* Swift strips whitespaces at both beginning and end. */
  // 前缀和目标分别去除首尾空白后再识别特殊语法。
  boost::algorithm::trim(designator);
  boost::algorithm::trim(designatee);

  // 非点前缀使用原始完整标识，避免丢失用户名前半段。
  if (! boost::algorithm::starts_with(designator, ".")) {
    return user_to_grant(dpp, driver, uid, perm);
  }
  // 仅不含写位的授权可以采用已知来源语法。
  if ((perm & SWIFT_PERM_WRITE) == 0 && is_referrer(designator)) {
    /* HTTP referrer-based ACLs aren't acceptable for writes. */
    return referrer_to_grant(designatee, perm);
  }

  // 未识别的点前缀和写头中的来源规则都让本条解析失败。
  return std::nullopt;
}

// 为账户某个角色数组中的每个成员登记相同的权限。
static void add_grants(const DoutPrefixProvider* dpp,
                       rgw::sal::Driver* driver,
                       const std::vector<std::string>& uids,
                       uint32_t perm, RGWAccessControlList& acl)
{
  // 逐项转换，保留同一成员在不同数组中的独立授权。
  for (const auto& uid : uids) {
    ACLGrant grant;
    // 账户通配项直接登记为组，无需保存来源匹配顺序。
    if (uid_is_public(uid)) {
      grant.set_group(ACL_GROUP_ALL_USERS, perm);
    } else  {
      // 其余成员按用户标识加载，不走容器来源语法。
      grant = user_to_grant(dpp, driver, uid, perm);
    }
    // 同时更新授权明细和鉴权时读取的权限表。
    acl.add_grant(grant);
  }
}

namespace rgw::swift {

// 用本次提供的容器头构造新策略，并标记哪些方向已被替换。
int create_container_policy(const DoutPrefixProvider *dpp,
                            rgw::sal::Driver* driver,
                            const ACLOwner& owner,
                            const char* read_list,
                            const char* write_list,
                            uint32_t& rw_mask,
                            RGWAccessControlPolicy& policy)
{
  // 先登记所有者的完全控制，后面逐条追加头中的对象授权。
  policy.create_default(owner.id, owner.display_name);
  auto& acl = policy.get_acl();

  // 空指针表示没有更新读方向，非空的空串则表示清空读列表。
  if (read_list) {
    // 按空格或逗号分隔，按输入顺序登记来源规则。
    for (std::string_view uid : ceph::split(read_list, " ,")) {
      // 读方向允许用户和合法来源表达式。
      auto grant = parse_grant(dpp, driver, std::string{uid}, SWIFT_PERM_READ);
      // 任一项无效即返回参数错误，已加入的条目不会在此回滚。
      if (!grant) {
        ldpp_dout(dpp, 4) << "ERROR: failed to parse read acl grant "
            << uid << dendl;
        return -EINVAL;
      }
      // 有效条目立即登记，使后面的来源项可覆盖前项。
      acl.add_grant(*grant);
    }
    // 整个读头解析成功才标记该方向，空列表也会置位。
    rw_mask |= SWIFT_PERM_READ;
  }
  // 写方向独立判定，缺少此头时可从旧策略补回。
  if (write_list) {
    // 按相同分隔符依次取出写入主体。
    for (std::string_view uid : ceph::split(write_list, " ,")) {
      // 传入写位使解析器拒绝来源表达式。
      auto grant = parse_grant(dpp, driver, std::string{uid}, SWIFT_PERM_WRITE);
      // 若此时失败，之前已处理的读头仍在输出参数中。
      if (!grant) {
        ldpp_dout(dpp, 4) << "ERROR: failed to parse write acl grant "
            << uid << dendl;
        return -EINVAL;
      }
      // 同一用户的读写明细分别保留，鉴权时再取并集。
      acl.add_grant(*grant);
    }
    // 累加写标志，保留先前成功设置的读标志。
    rw_mask |= SWIFT_PERM_WRITE;
  }
  return 0;
}

// 更新部分容器头时，从原策略补齐本次未指定的方向。
void merge_policy(uint32_t rw_mask, const RGWAccessControlPolicy& src,
                  RGWAccessControlPolicy& dest)
{
  /* rw_mask&SWIFT_PERM_READ => setting read acl,
   * rw_mask&SWIFT_PERM_WRITE => setting write acl
   * when bit is cleared, copy matching elements from old.
   */
  // 两个方向都已指定时不再复制旧授权。
  if (rw_mask == (SWIFT_PERM_READ|SWIFT_PERM_WRITE)) {
    return;
  }
  // 翻转两个方向位，把更新范围转换成需要保留的范围。
  rw_mask ^= (SWIFT_PERM_READ|SWIFT_PERM_WRITE);
  // 遍历旧明细而非权限汇总，以便保留同键条目和来源顺序。
  for (const auto &iter: src.get_acl().get_grant_map()) {
    const ACLGrant& grant = iter.second;
    // 在副本上计算筛选位，复制时仍使用原授权。
    uint32_t perm = grant.get_permission().get_permissions();
    if (const auto* referer = grant.get_referer(); referer) {
      // 没有主机模式的来源条目不参与合并。
      if (referer->url_spec.empty()) {
        continue;
      }
      // 零权限排除项归读头管理，临时补读位以通过筛选。
      if (perm == 0) {
        /* We need to carry also negative, HTTP referrer-based ACLs. */
        perm = SWIFT_PERM_READ;
      }
    }
    // 只要与保留方向有交集就复制整条，原有零值也不会被改写。
    if (perm & rw_mask) {
      dest.get_acl().add_grant(grant);
    }
  }
}

// 从授权明细恢复容器读写响应头。
void format_container_acls(const RGWAccessControlPolicy& policy,
                           std::string& read, std::string& write)
{
  // 逐条回显以保留多条同键授权和来源规则的先后关系。
  for (const auto& [k, grant] : policy.get_acl().get_grant_map()) {
    const uint32_t perm = grant.get_permission().get_permissions();
    std::string id;
    std::string url_spec;
    // 规范用户以完整标识输出，忽略显示名。
    if (const auto user = grant.get_user(); user) {
      id = to_string(user->id);
    } else if (const auto group = grant.get_group(); group) {
      // 组分支只有所有人组具有对应的 Swift 通配写法。
      if (group->type == ACL_GROUP_ALL_USERS) {
        id = SWIFT_GROUP_ALL_USERS;
      }
    } else if (const auto referer = grant.get_referer(); referer) {
      // 取出来源模式，空模式不产生响应条目。
      url_spec = referer->url_spec;
      if (url_spec.empty()) {
        continue;
      }
      // 零权限需恢复减号，否则会把排除项回显成允许项。
      id = (perm != 0) ? ".r:" + url_spec : ".r:-" + url_spec;
    }
    // 优先输出到读头，单条同时含读写位时不会再进入写分支。
    if (perm & SWIFT_PERM_READ) {
      // 仅在已有内容后补分隔符，允许向已有输出追加。
      if (!read.empty()) {
        read.append(",");
      }
      read.append(id);
    } else if (perm & SWIFT_PERM_WRITE) {
      // 写列表单独维护分隔符，避免与读列表相互影响。
      if (!write.empty()) {
        write.append(",");
      }
      write.append(id);
    } else if (perm == 0 && !url_spec.empty()) {
      // 零权限来源没有读位，仍须作为排除项追加到读头。
      /* only X-Container-Read headers support referers */
      if (!read.empty()) {
        read.append(",");
      }
      read.append(id);
    }
  }
}

// 把账户访问控制头中的角色数组映射为授权列表。
int create_account_policy(const DoutPrefixProvider* dpp,
                          rgw::sal::Driver* driver,
                          const ACLOwner& owner,
                          const std::string& acl_str,
                          RGWAccessControlPolicy& policy)
{
  // 先建立所有者授权，即使没有角色数组也有默认策略。
  policy.create_default(owner.id, owner.display_name);
  auto& acl = policy.get_acl();

  JSONParser parser;
  // JSON 语法错误直接返回参数错误，调用方不能采用部分策略。
  if (!parser.parse(acl_str)) {
    ldpp_dout(dpp, 0) << "ERROR: JSONParser::parse returned error=" << dendl;
    return -EINVAL;
  }

  // 分别查找三种角色，字段缺失或类型不是数组时跳过该角色。
  JSONObjIter iter = parser.find_first("admin");
  if (!iter.end() && (*iter)->is_array()) {
    std::vector<std::string> admin;
    // 读取管理员标识列表，按条目保留授权。
    decode_json_obj(admin, *iter);
    ldpp_dout(dpp, 0) << "admins: " << admin << dendl;

    // 管理员获得通用完全控制。
    add_grants(dpp, driver, admin, SWIFT_PERM_ADMIN, acl);
  }

  // 读写角色独立解析，同一成员可以同时出现在其他数组。
  iter = parser.find_first("read-write");
  if (!iter.end() && (*iter)->is_array()) {
    std::vector<std::string> readwrite;
    // 将读写数组解为用户或公共组标识。
    decode_json_obj(readwrite, *iter);
    ldpp_dout(dpp, 0) << "read-write: " << readwrite << dendl;

    // 每个成员用一条明细同时登记对象读写位。
    add_grants(dpp, driver, readwrite, SWIFT_PERM_RWRT, acl);
  }

  // 最后独立检查只读角色数组。
  iter = parser.find_first("read-only");
  if (!iter.end() && (*iter)->is_array()) {
    std::vector<std::string> readonly;
    // 提取只读成员供统一登记。
    decode_json_obj(readonly, *iter);
    ldpp_dout(dpp, 0) << "read-only: " << readonly << dendl;

    // 只读角色仅获得对象读位。
    add_grants(dpp, driver, readonly, SWIFT_PERM_READ, acl);
  }

  return 0;
}

// 将账户明细按可表达的最高角色分组，生成可选的响应头。
auto format_account_acl(const RGWAccessControlPolicy& policy)
  -> std::optional<std::string>
{
  // 取所有者用于过滤默认授权。
  const ACLOwner& owner = policy.get_owner();

  std::vector<std::string> admin;
  std::vector<std::string> readwrite;
  std::vector<std::string> readonly;

  /* Partition the grant map into three not-overlapping groups. */
  // 每次只对一条明细分类，不跨条目合并同一用户。
  for (const auto& item : policy.get_acl().get_grant_map()) {
    const ACLGrant& grant = item.second;
    const uint32_t perm = grant.get_permission().get_permissions();

    std::string id;
    if (const auto user = grant.get_user(); user) {
      // 排除所有者自身的明细，避免将默认权限列为显式委派。
      if (owner.id == user->id) {
        continue;
      }
      id = to_string(user->id);
    } else if (const auto group = grant.get_group(); group) {
      // 账户响应只能表示所有人组，跳过其他组。
      if (group->type != ACL_GROUP_ALL_USERS) {
        continue;
      }
      // 将所有人组还原为 Swift 通配标识。
      id = SWIFT_GROUP_ALL_USERS;
    } else {
      // 邮箱、具体来源等主体不进入账户角色数组。
      continue;
    }

    // 先要求通用完全控制的所有位都存在。
    if (SWIFT_PERM_ADMIN == (perm & SWIFT_PERM_ADMIN)) {
      admin.insert(admin.end(), id);
    } else if (SWIFT_PERM_RWRT == (perm & SWIFT_PERM_RWRT)) {
      // 同时包含两个对象位才归读写角色。
      readwrite.insert(readwrite.end(), id);
    } else if (SWIFT_PERM_READ == (perm & SWIFT_PERM_READ)) {
      // 余下带读位的条目归只读，单独写位没有对应角色。
      readonly.insert(readonly.end(), id);
    } else {
      // FIXME: print a warning
    }
  }

  /* If there is no grant to serialize, let's exit earlier to not return
   * an empty JSON object which brakes the functional tests of Swift. */
  // 三组均空时向响应层表示无需发送这个头。
  if (admin.empty() && readwrite.empty() && readonly.empty()) {
    return std::nullopt;
  }

  /* Serialize the groups. */
  JSONFormatter formatter;

  // 只序列化非空角色数组，保持 Swift 账户头的结构。
  formatter.open_object_section("acl");
  if (!readonly.empty()) {
    encode_json("read-only", readonly, &formatter);
  }
  if (!readwrite.empty()) {
    encode_json("read-write", readwrite, &formatter);
  }
  if (!admin.empty()) {
    encode_json("admin", admin, &formatter);
  }
  formatter.close_section();

  std::ostringstream oss;
  // 将完整 JSON 对象写入字符串流后交给响应层。
  formatter.flush(oss);

  return oss.str();
}

} // namespace rgw::swift
