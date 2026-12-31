// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <string.h>

#include <iostream>
#include <map>

#include "include/types.h"
#include "common/split.h"

#include "rgw_acl_s3.h"
#include "driver/rados/rgw_user.h"
#include "rgw_sal.h"

#define dout_subsys ceph_subsys_rgw



#define RGW_URI_ALL_USERS	"http://acs.amazonaws.com/groups/global/AllUsers"
#define RGW_URI_AUTH_USERS	"http://acs.amazonaws.com/groups/global/AuthenticatedUsers"

using namespace std;

// 所有用户组包含匿名访问者，读写 XML 时都使用这个固定地址。
static string rgw_uri_all_users = RGW_URI_ALL_USERS;
// 已认证用户组有独立地址，不能与允许匿名访问的组混用。
static string rgw_uri_auth_users = RGW_URI_AUTH_USERS;

// 一个 Permission 节点只解释自身文本，父级 Grant 再选取权限节点。
class ACLPermission_S3 : public XMLObj
{
public:
  // 零表示尚未识别权限，成功闭合后保存对应的权限位。
  uint32_t flags = 0;

  // 返回假会使整份 XML 解析失败，未知权限不会被静默忽略。
  bool xml_end(const char *el) override;
};

// 把内部权限位写成 S3 的 Permission 元素。
void to_xml(ACLPermission perm, std::ostream& out)
{
  // 只检查 S3 定义的四个位，其他内部权限不单独输出。
  const uint32_t flags = perm.get_permissions();
  // 四个位齐全时只写一次完全控制，附带其他位也不影响判断。
  if ((flags & RGW_PERM_FULL_CONTROL) == RGW_PERM_FULL_CONTROL) {
   out << "<Permission>FULL_CONTROL</Permission>";
  } else {
    // 部分权限逐位独立输出，同一授权可写出多个元素。
    if (flags & RGW_PERM_READ)
      out << "<Permission>READ</Permission>";
    // 写权限与读权限独立，已有读权限也要继续检查。
    if (flags & RGW_PERM_WRITE)
      out << "<Permission>WRITE</Permission>";
    // 读取访问控制策略有独立权限位，不能从普通读权限推断。
    if (flags & RGW_PERM_READ_ACP)
      out << "<Permission>READ_ACP</Permission>";
    // 修改策略同样需要单独表达，普通写权限不包含这一位。
    if (flags & RGW_PERM_WRITE_ACP)
      out << "<Permission>WRITE_ACP</Permission>";
  }
}

// 在元素闭合时将完整文本按不区分大小写的名称映射为权限位。
bool ACLPermission_S3::xml_end(const char *el)
{
  // 比较的是节点文本，未在这里去除首尾空白。
  const char *s = data.c_str();
  // 普通读取只置读位，识别后立即结束本节点的解析。
  if (strcasecmp(s, "READ") == 0) {
    flags |= RGW_PERM_READ;
    return true;
  // 普通写入与修改访问控制策略分别编码。
  } else if (strcasecmp(s, "WRITE") == 0) {
    flags |= RGW_PERM_WRITE;
    return true;
  // 读取 ACL 的请求检查读策略位。
  } else if (strcasecmp(s, "READ_ACP") == 0) {
    flags |= RGW_PERM_READ_ACP;
    return true;
  // 更新 ACL 的请求检查写策略位。
  } else if (strcasecmp(s, "WRITE_ACP") == 0) {
    flags |= RGW_PERM_WRITE_ACP;
    return true;
  // 完全控制一次置齐四个 S3 权限位。
  } else if (strcasecmp(s, "FULL_CONTROL") == 0) {
    flags |= RGW_PERM_FULL_CONTROL;
    return true;
  }
  // 空文本或未知名称使解析器记录失败。
  return false;
}


// 集中转换 Grantee 的类型枚举和区分大小写的 xsi:type 字面值。
class ACLGranteeType_S3 {
public:
  // 输出的类型决定客户端应按哪种字段解释受让者。
  static const char *to_string(ACLGranteeType type) {
    switch (type.get_type()) {
    // 规范身份使用 ID 标识用户或账户。
    case ACL_TYPE_CANON_USER:
      return "CanonicalUser";
    // 邮箱类型使用协议规定的完整类型名。
    case ACL_TYPE_EMAIL_USER:
      return "AmazonCustomerByEmail";
    // 预定义组通过 URI 标识。
    case ACL_TYPE_GROUP:
      return "Group";
     // 无对应 S3 名称的类型输出占位文本。
     default:
      return "unknown";
    }
  }

  // 解析类型属性，未知值留给 Grant 的闭合回调拒绝。
  static void set(const char *s, ACLGranteeType& type) {
    // 空指针直接标记未知，避免传给字符串比较。
    if (!s) {
      type.set(ACL_TYPE_UNKNOWN);
      return;
    }
    // 只有大小写完全匹配才按规范身份读取 ID。
    if (strcmp(s, "CanonicalUser") == 0)
      type.set(ACL_TYPE_CANON_USER);
    // 邮箱类型在后续解析授权时还要查询实际身份。
    else if (strcmp(s, "AmazonCustomerByEmail") == 0)
      type.set(ACL_TYPE_EMAIL_USER);
    // 组类型只接受预定义组地址，地址校验留到授权转换阶段。
    else if (strcmp(s, "Group") == 0)
      type.set(ACL_TYPE_GROUP);
    // 未识别的文本不能沿用传入对象之前的类型。
    else
      type.set(ACL_TYPE_UNKNOWN);
  }
};

// 保存 Grantee 的属性及子节点，由父级 Grant 统一检查字段组合。
class ACLGrantee_S3 : public XMLObj
{
public:
  // 受让者的属性和文本由 XMLObj 管理。
  ACLGrantee_S3() {}
  virtual ~ACLGrantee_S3() override {}

  // 此处的双参数声明与解析器调用的三参数基类接口不同。
  bool xml_start(const char *el, const char **attr);
};

// Owner 和规范受让者共用 ID 节点，身份类型由后续解析决定。
class ACLID_S3 : public XMLObj
{
public:
  // 节点由解析器创建和释放，文本存放在基类中。
  ACLID_S3() {}
  ~ACLID_S3() override {}
  // 返回节点内部文本的引用，授权在解析树销毁前将其复制出来。
  string& to_str() { return data; }
};

// 暂存组地址，节点本身不判断组是否受支持。
class ACLURI_S3 : public XMLObj
{
public:
  // 地址文本随解析树释放，父节点只复制其内容。
  ACLURI_S3() {}
  ~ACLURI_S3() override {}
};

// 暂存邮箱地址，实际身份查询推迟到 XML 结构检查通过后。
class ACLEmail_S3 : public XMLObj
{
public:
  // 邮箱节点沿用基类的文本收集和释放方式。
  ACLEmail_S3() {}
  ~ACLEmail_S3() override {}
};

// 表示可选的显示名，身份查找仍以 ID 或邮箱为准。
class ACLDisplayName_S3 : public XMLObj
{
public:
 // 显示名由解析器填入节点，节点无需自行查找用户。
 ACLDisplayName_S3() {}
 ~ACLDisplayName_S3() override {}
};

// 从 Owner 子树收集声明的身份，交给策略解析阶段核验。
class ACLOwner_S3 : public XMLObj
{
public:
  // 保存原始 ID 文本，尚未区分用户与账户。
  std::string id;
  // 非空显示名可在身份核验成功后覆盖查得的名称。
  std::string display_name;

  // 闭合时检查必需的 ID 节点，元素存在性与身份有效性分开判断。
  bool xml_end(const char *el) override;
};

// 从 Owner 中提取首个 ID 和可选的显示名。
bool ACLOwner_S3::xml_end(const char *el) {
  // 重复的 ID 不会在这里合并，只取首个匹配节点。
  ACLID_S3 *acl_id = static_cast<ACLID_S3 *>(find_first("ID"));
  // 显示名只读取节点文本，不参与身份解析。
  ACLID_S3 *acl_name = static_cast<ACLID_S3 *>(find_first("DisplayName"));

  // ID is mandatory
  // 缺少 ID 会使解析失败，存在但内容为空仍会进入后续查验。
  if (!acl_id)
    return false;
  // 复制标识文本，使后续转换无需再遍历子节点。
  id = acl_id->get_data();

  // DisplayName is optional
  // 有显示名时保留请求提供的内容。
  if (acl_name)
    display_name = acl_name->get_data();
  // 缺省名称用空串表示，后续保留驱动返回的名称。
  else
    display_name = "";

  return true;
}

// 按 S3 响应格式写出策略所有者。
void to_xml(const ACLOwner& o, std::ostream& out)
{
  // 将用户或账户标识统一转换为可输出的 ID。
  const std::string s = to_string(o.id);
  // 空标识会省略整个 Owner，显示名不能单独构成所有者。
  if (s.empty())
    return;
  out << "<Owner>" << "<ID>" << s << "</ID>";
  // 只有已有名称时才追加可选的 DisplayName。
  if (!o.display_name.empty())
    out << "<DisplayName>" << o.display_name << "</DisplayName>";
  out << "</Owner>";
}

// 一条 Grant 把受让者的标识字段和权限节点联系起来。
class ACLGrant_S3 : public XMLObj
{
public:
  // 类型取自 Grantee 属性，决定哪个标识字段必需。
  ACLGranteeType type;
  // 规范身份的原始 ID，稍后由驱动核验。
  std::string id;
  // 暂存请求中的受让者名称，生成规范授权时另取驱动中的名称。
  std::string name;
  // 组的完整地址，转换时只接受已知 URI。
  std::string uri;
  // 邮箱受让者的查找条件，解析成功后转换为规范身份。
  std::string email;
  // 借用解析树中首个 Permission 节点，未找到时保持为空。
  ACLPermission_S3* permission = nullptr;

  // 受让者、权限或类型所需的子节点缺失都会返回假。
  bool xml_end(const char *el) override;
  // 解析器通过 XMLObj 的三参数入口建立节点关系。
  bool xml_start(const char *el, const char **attr);
};

// 在子元素闭合后按受让者类型检查一条授权的结构。
bool ACLGrant_S3::xml_end(const char *el) {
  ACLGrantee_S3 *acl_grantee;
  ACLID_S3 *acl_id;
  ACLURI_S3 *acl_uri;
  ACLEmail_S3 *acl_email;
  ACLDisplayName_S3 *acl_name;

  // 只在当前 Grant 下取第一个 Grantee，避免混用其他授权的身份。
  acl_grantee = static_cast<ACLGrantee_S3 *>(find_first("Grantee"));
  // 没有受让者就无法确定权限授予谁。
  if (!acl_grantee)
    return false;
  string type_str;
  // 必须显式给出类型，不从 ID 或 URI 等子元素猜测。
  if (!acl_grantee->get_attr("xsi:type", type_str))
    return false;

  // 将类型名转成枚举，未识别的名称落入下方拒绝分支。
  ACLGranteeType_S3::set(type_str.c_str(), type);

  // 只使用首个 Permission，后续同名节点的权限位不会累加。
  permission = static_cast<ACLPermission_S3*>(find_first("Permission"));
  // 缺失权限节点时停止，后续转换依赖这个指针可解引用。
  if (!permission)
    return false;

  // 各类型只读取自己需要的标识，不接受其他字段替代。
  switch (type.get_type()) {
  case ACL_TYPE_CANON_USER:
    // 规范身份必须有 ID，单独提供显示名不足以定位用户。
    acl_id = static_cast<ACLID_S3 *>(acl_grantee->find_first("ID"));
    if (!acl_id)
      return false;
    // 将节点文本复制到当前授权，等整份策略通过解析后再查身份。
    id = acl_id->to_str();
    // 显示名可省略，后续规范授权使用查得的名称。
    acl_name = static_cast<ACLDisplayName_S3 *>(acl_grantee->find_first("DisplayName"));
    if (acl_name)
      name = acl_name->get_data();
    break;
  case ACL_TYPE_GROUP:
    // 组必须提供 URI，具体组名在转换授权时校验。
    acl_uri = static_cast<ACLURI_S3 *>(acl_grantee->find_first("URI"));
    if (!acl_uri)
      return false;
    // 保留完整地址供精确匹配。
    uri = acl_uri->get_data();
    break;
  case ACL_TYPE_EMAIL_USER:
    // 邮箱类型必须包含 EmailAddress，空文本另由授权转换拒绝。
    acl_email = static_cast<ACLEmail_S3 *>(acl_grantee->find_first("EmailAddress"));
    if (!acl_email)
      return false;
    // 复制邮箱供驱动查找对应的用户或账户。
    email = acl_email->get_data();
    break;
  // 未知类型即使带有可识别的子节点也拒绝。
  default:
    // unknown user type
    return false;
  };
  // 此时只确认授权结构完整，身份仍待核验。
  return true;
}

// 将一条内部授权写成 S3 可读取的受让者和权限。
void to_xml(const ACLGrant& grant, ostream& out)
{
  // 先取得权限掩码，决定是否需要输出整个 Grant。
  const ACLPermission perm = grant.get_permission();

  /* only show s3 compatible permissions */
  // 四个 S3 权限位都未设置时连受让者也不输出。
  if (!(perm.get_permissions() & RGW_PERM_ALL_S3))
    return;

  // 用授权类型生成 xsi:type，后面的标识字段取自同一条授权。
  const std::string type = ACLGranteeType_S3::to_string(grant.get_type());

  out << "<Grant>" <<
         "<Grantee xmlns:xsi=\"http://www.w3.org/2001/XMLSchema-instance\" xsi:type=\"" << type << "\">";

  // 规范身份输出实际 ID，显示名只作补充。
  if (const auto* user = grant.get_user(); user) {
    out << "<ID>" << user->id << "</ID>";
    // 无名称时省略该元素，仍可凭 ID 识别。
    if (user->name.size()) {
      out << "<DisplayName>" << user->name << "</DisplayName>";
    }
  // 内部仍以邮箱保存的授权直接输出邮箱地址。
  } else if (const auto* email = grant.get_email(); email) {
    out << "<EmailAddress>" << email->address << "</EmailAddress>";
  // 组授权需要把枚举还原为 S3 的组地址。
  } else if (const auto* group = grant.get_group(); group) {
    std::string uri;
    // 此处未检查转换结果，未知组会写出空 URI。
    rgw::s3::acl_group_to_uri(group->type, uri);
    out << "<URI>" << uri << "</URI>";
  }
  out << "</Grantee>";
  // 权限与 Grantee 同属 Grant，必须在关闭 Grantee 后写出。
  to_xml(perm, out);
  out << "</Grant>";
}

// 对应授权列表容器，具体条目由各自的 Grant 节点校验。
class RGWAccessControlList_S3 : public XMLObj
{
public:
  // 列表闭合不要求至少有一条授权。
  bool xml_end(const char *el) override;
};

// 空列表也能通过，授权数量上限由设置 ACL 的操作另行检查。
bool RGWAccessControlList_S3::xml_end(const char *el) {
  return true;
}

// 从逐条保存的授权生成列表，保留同一身份的多条记录。
void to_xml(const RGWAccessControlList& acl, std::ostream& out)
{
  out << "<AccessControlList>";
  // 遍历授权明细，按身份合并后的权限掩码无法还原每条记录。
  for (const auto& p : acl.get_grant_map()) {
    // 单条输出会过滤不含 S3 权限的记录。
    to_xml(p.second, out);
  }
  out << "</AccessControlList>";
}

// 将一个请求环境变量名与它授予的权限绑定。
struct s3_acl_header {
  // 同一头内所有受让者共用此掩码，零标记表尾。
  int rgw_perm;
  // 保存网关环境中的头名称，供 RGWEnv 精确查找。
  const char *http_header;
};

// 按身份类型从存储驱动读取显示名，查询失败时保留原错误码。
static int read_owner_display_name(const DoutPrefixProvider* dpp,
                                   optional_yield y, rgw::sal::Driver* driver,
                                   const rgw_owner& owner, std::string& name)
{
  // 根据所有者变体选择用户或账户查询，两条路径都传递请求的让出上下文。
  return std::visit(fu2::overload(
      [&] (const rgw_user& uid) {
        // 先取得用户句柄，只有加载用户元数据后才能确认身份存在。
        auto user = driver->get_user(uid);
        // 读取失败时不使用句柄里的默认名称。
        int r = user->load_user(dpp, y);
        // 成功后复制名称，避免把局部用户句柄中的引用传给调用者。
        if (r >= 0) {
          name = user->get_display_name();
        }
        return r;
      },
      [&] (const rgw_account_id& account_id) {
        // 账户查询同时返回属性和版本信息，此处只消费账户名称。
        RGWAccountInfo info;
        rgw::sal::Attrs attrs;
        RGWObjVersionTracker objv;
        // 按账户 ID 加载记录，无需把账户解释为普通用户。
        int r = driver->load_account_by_id(dpp, y, account_id, info, attrs, objv);
        // 仅在查询成功时更新输出，失败由上层按输入来源转换。
        if (r >= 0) {
          name = info.name;
        }
        return r;
      }), owner);
}

// 先从邮箱解析所有者标识，再读取对应身份的显示名。
static int read_aclowner_by_email(const DoutPrefixProvider* dpp,
                                  optional_yield y,
                                  rgw::sal::Driver* driver,
                                  std::string_view email,
                                  ACLOwner& aclowner)
{
  // 驱动把查到的用户或账户 ID 直接写入输出对象。
  int ret = driver->load_owner_by_email(dpp, y, email, aclowner.id);
  // 邮箱查询失败时不再尝试凭 ID 读取名称。
  if (ret < 0) {
    return ret;
  }
  // 第二次查询仍可能失败，此时输出可能已有 ID，不能据此生成授权。
  return read_owner_display_name(dpp, y, driver, aclowner.id,
                                 aclowner.display_name);
}

// 将授权头中一个带类型的受让者转换为内部授权。
static int parse_grantee_str(const DoutPrefixProvider* dpp,
                             optional_yield y,
                             rgw::sal::Driver* driver,
                             const std::string& grantee_str,
                             const s3_acl_header* perm,
                             ACLGrant& grant)
{
  string id_type, id_val_quoted;
  // 权限来自头名称，受让者字符串只指定授权对象。
  int rgw_perm = perm->rgw_perm;
  int ret;

  // 拆分标识类型和取值，语法错误直接交还头解析器。
  ret = parse_key_value(grantee_str, id_type, id_val_quoted);
  // 拆分失败时不能继续把残缺的取值当作身份查找。
  if (ret < 0)
    return ret;

  // 去掉取值外层引号后再查邮箱、ID 或组地址。
  string id_val = rgw_trim_quotes(id_val_quoted);

  // 头内的类型名忽略大小写，邮箱需要解析成规范身份。
  if (strcasecmp(id_type.c_str(), "emailAddress") == 0) {
    ACLOwner owner;
    // 通过驱动同时取得实际标识和显示名。
    ret = read_aclowner_by_email(dpp, y, driver, id_val, owner);
    // 头路径保留查询错误码，不套用 XML 路径的邮箱错误映射。
    if (ret < 0)
      return ret;

    // 保存查得的规范身份，后续授权不依赖邮箱文本。
    grant.set_canon(owner.id, owner.display_name, rgw_perm);
  // 直接提供 ID 时仍要验证对应的身份存在。
  } else if (strcasecmp(id_type.c_str(), "id") == 0) {
    ACLOwner owner;
    // 区分用户与账户标识，以便选择正确的驱动查询。
    owner.id = parse_owner(id_val);
    // 从存储记录读取名称，调用者只需在头中指定 ID。
    ret = read_owner_display_name(dpp, y, driver,
                                  owner.id, owner.display_name);
    // 任一身份查询失败都跳过当前授权并终止解析。
    if (ret < 0)
      return ret;

    // 身份核验成功后才把头指定的权限绑定到该 ID。
    grant.set_canon(owner.id, owner.display_name, rgw_perm);
  // 组地址直接查预定义映射，无需读取用户记录。
  } else if (strcasecmp(id_type.c_str(), "uri") == 0) {
    ACLGroupTypeEnum gid = rgw::s3::acl_uri_to_group(id_val);
    // 未知组不能用空组代替，按非法参数返回。
    if (gid == ACL_GROUP_NONE)
      return -EINVAL;

    // 组授权保存组枚举，供按组汇总权限。
    grant.set_group(gid, rgw_perm);
  // 其他标识类型没有对应的 S3 头语义。
  } else {
    return -EINVAL;
  }

  return 0;
}

// 解析一种权限头，将其中的每个受让者分别追加到同一列表。
static int parse_acl_header(const DoutPrefixProvider* dpp,
                            optional_yield y, rgw::sal::Driver* driver,
                            const RGWEnv& env, const s3_acl_header* perm,
                            RGWAccessControlList& acl)
{
  // 按映射表中的环境变量名查找，缺失时得到空指针。
  const char* hacl = env.get(perm->http_header, nullptr);
  // 未提供此头属于正常情况，外层继续检查其他权限头。
  if (hacl == nullptr) {
    return 0;
  }

  // 逐个处理逗号分隔的受让者，每轮新建一条授权。
  for (std::string_view grantee : ceph::split(hacl, ",")) {
    ACLGrant grant;
    // 将当前片段与本头共用的权限一起解析。
    int ret = parse_grantee_str(dpp, y, driver, std::string{grantee}, perm, grant);
    // 首个错误立即上返，之前加入的记录仍留在策略中。
    if (ret < 0)
      return ret;

    // 保存授权明细并把权限按身份或组按位合并。
    acl.add_grant(grant);
  }

  return 0;
}

// 将预设 ACL 展开为逐条授权，调用者负责设置策略所有者。
static int create_canned(const ACLOwner& owner, const ACLOwner& bucket_owner,
                         const string& canned_acl, RGWAccessControlList& acl)
{
  // 桶所有者的 ID 用于去重，显示名用于需要补授的规范授权。
  const rgw_owner& bid = bucket_owner.id;
  const std::string& bname = bucket_owner.display_name;

  /* owner gets full control */
  {
    ACLGrant grant;
    // 首条完全控制授给传入的 owner，即使策略所有者已改为桶所有者。
    grant.set_canon(owner.id, owner.display_name, RGW_PERM_FULL_CONTROL);
    // 先加入基础授权，后面遇到非法预设名也不会撤销它。
    acl.add_grant(grant);
  }

  // 缺省和私有预设都只保留本次添加的基础授权。
  if (canned_acl.size() == 0 || canned_acl.compare("private") == 0) {
    return 0;
  }

  // 公开读把读取权授给包括匿名访问者在内的所有用户。
  if (canned_acl == "public-read") {
    ACLGrant grant;
    grant.set_group(ACL_GROUP_ALL_USERS, RGW_PERM_READ);
    // 组授权加入列表后也会登记到组权限表。
    acl.add_grant(grant);
  // 公开读写分两条保存，便于逐条输出读和写权限。
  } else if (canned_acl == "public-read-write") {
    ACLGrant grant;
    grant.set_group(ACL_GROUP_ALL_USERS, RGW_PERM_READ);
    // 先复制读授权，再复用局部变量构造写授权。
    acl.add_grant(grant);
    // 第二条只授予写权限，与前一条在组权限表中合并。
    grant.set_group(ACL_GROUP_ALL_USERS, RGW_PERM_WRITE);
    acl.add_grant(grant);
  // 认证读只覆盖已认证组，不包含匿名读取。
  } else if (canned_acl == "authenticated-read") {
    ACLGrant grant;
    grant.set_group(ACL_GROUP_AUTHENTICATED_USERS, RGW_PERM_READ);
    // 保留已认证组的独立授权记录。
    acl.add_grant(grant);
  // 桶所有者读权限只需补给与基础授权不同的身份。
  } else if (canned_acl == "bucket-owner-read") {
    // 同一 ID 已获完全控制，无需再追加读授权。
    if (bid != owner.id) {
      ACLGrant grant;
      grant.set_canon(bid, bname, RGW_PERM_READ);
      // 将桶所有者的读权限与原有完全控制授权分别保存。
      acl.add_grant(grant);
    }
  // 此预设除基础授权外还要求桶所有者有完全控制。
  } else if (canned_acl == "bucket-owner-full-control") {
    // 两个身份相同时跳过重复的完全控制记录。
    if (bid != owner.id) {
      ACLGrant grant;
      grant.set_canon(bid, bname, RGW_PERM_FULL_CONTROL);
      // 身份不同时保留双方各自的完全控制授权。
      acl.add_grant(grant);
    }
  // 未知名称返回非法参数，调用者不能把已有基础授权当作成功结果。
  } else {
    return -EINVAL;
  }

  return 0;
}

// 策略根节点在闭合时检查两个必需的子树。
class RGWAccessControlPolicy_S3 : public XMLObj
{
public:
  // 这里只检查结构，存储驱动的身份查验在整份文档解析后进行。
  bool xml_end(const char *el) override;
};

// 检查授权列表和所有者是否同时存在。
bool RGWAccessControlPolicy_S3::xml_end(const char *el) {
  // 列表可以没有 Grant，但列表节点本身不能缺失。
  RGWAccessControlList_S3 *s3acl =
      static_cast<RGWAccessControlList_S3 *>(find_first("AccessControlList"));
  if (!s3acl)
    return false;

  // 另外要求存在 Owner，其 ID 已由子节点闭合回调检查。
  ACLOwner_S3 *owner_p = static_cast<ACLOwner_S3 *>(find_first("Owner"));
  // 没有所有者时使整份策略解析失败。
  if (!owner_p)
    return false;
  return true;
}

// 用 S3 命名空间封装所有者及授权列表。
void to_xml(const RGWAccessControlPolicy& p, std::ostream& out)
{
  out << "<AccessControlPolicy xmlns=\"" << XMLNS_AWS_S3 << "\">";
  // 先写策略所有者，空 ID 会让该元素被省略。
  to_xml(p.get_owner(), out);
  // 即使没有可输出的授权也保留列表容器。
  to_xml(p.get_acl(), out);
  out << "</AccessControlPolicy>";
}

// 按表中顺序检查五种显式授权头，一个请求可同时提供多种权限。
static const s3_acl_header acl_header_perms[] = {
  {RGW_PERM_READ, "HTTP_X_AMZ_GRANT_READ"},
  {RGW_PERM_WRITE, "HTTP_X_AMZ_GRANT_WRITE"},
  {RGW_PERM_READ_ACP,"HTTP_X_AMZ_GRANT_READ_ACP"},
  {RGW_PERM_WRITE_ACP, "HTTP_X_AMZ_GRANT_WRITE_ACP"},
  {RGW_PERM_FULL_CONTROL, "HTTP_X_AMZ_GRANT_FULL_CONTROL"},
  // 零掩码终止遍历，空头名不会传入环境查询。
  {0, NULL}
};

// 把结构已通过检查的 XML 授权转成内部授权，并按 S3 语义报告身份错误。
static int resolve_grant(const DoutPrefixProvider* dpp, optional_yield y,
                         rgw::sal::Driver* driver, ACLGrant_S3& xml_grant,
                         ACLGrant& grant, std::string& err_msg)
{
  // Grant 闭合时已确认权限节点存在，此时解析器仍持有该节点。
  const uint32_t perm = xml_grant.permission->flags;

  ACLOwner owner;
  // 按类型选择身份查验方式，只有成功的分支才填充输出授权。
  switch (xml_grant.type.get_type()) {
  case ACL_TYPE_EMAIL_USER:
    // 邮箱元素存在但没有文本时直接返回非法参数。
    if (xml_grant.email.empty()) {
      return -EINVAL;
    }
    // 非空邮箱的查找或名称读取失败都映射为无法解析邮箱。
    if (read_aclowner_by_email(dpp, y, driver, xml_grant.email, owner) < 0) {
      ldpp_dout(dpp, 10) << "grant user email not found or other error" << dendl;
      err_msg = "The e-mail address you provided does not match any account on record.";
      return -ERR_UNRESOLVABLE_EMAIL;
    }
    // 授权只保留解析出的规范身份和权限位。
    grant.set_canon(owner.id, owner.display_name, perm);
    return 0;

  case ACL_TYPE_CANON_USER:
    // 将 XML 中的 ID 解析为驱动能够区分的用户或账户标识。
    owner.id = parse_owner(xml_grant.id);
    // 查不到身份或读取出错时统一报告规范用户 ID 无效。
    if (read_owner_display_name(dpp, y, driver, owner.id,
                                owner.display_name) < 0) {
      ldpp_dout(dpp, 10) << "grant user does not exist: " << xml_grant.id << dendl;
      err_msg = "Invalid CanonicalUser id";
      return -EINVAL;
    }
    // 采用存储中的名称，忽略请求给受让者填写的显示名。
    grant.set_canon(owner.id, owner.display_name, perm);
    return 0;

  case ACL_TYPE_GROUP:
    // 只有能映射到已知组的 URI 才能用于组授权。
    if (const auto group = rgw::s3::acl_uri_to_group(xml_grant.uri);
        group != ACL_GROUP_NONE) {
      // 直接保存组枚举，不创建用户记录。
      grant.set_group(group, perm);
      return 0;
    // 未知地址保留组错误说明，供请求层返回。
    } else {
      ldpp_dout(dpp, 10) << "bad grant group: " << xml_grant.uri << dendl;
      err_msg = "Invalid group uri";
      return -EINVAL;
    }

  // 来源网址和未知类型都不属于这里支持的 S3 受让者。
  case ACL_TYPE_REFERER:
  case ACL_TYPE_UNKNOWN:
  default:
    err_msg = "Invalid Grantee type";
    return -EINVAL;
  }
}

// 解析器按元素名称分配专用节点，让各节点在闭合时检查自身结构。
/**
 * Interfaces with the webserver's XML handling code
 * to parse it in a way that makes sense for the rgw.
 */
class RGWACLXMLParser_S3 : public RGWXMLParser
{
  // 借用请求的 Ceph 上下文，节点分配不接管其所有权。
  CephContext *cct;

  // 返回专用节点交给基类管理，空指针表示改用通用节点。
  XMLObj *alloc_obj(const char *el) override;
public:
  // 上下文由调用者提供，解析树的寿命由当前解析器控制。
  explicit RGWACLXMLParser_S3(CephContext *_cct) : cct(_cct) {}
};

// 为已知的 ACL 元素选择负责收集字段或校验结构的节点。
XMLObj *RGWACLXMLParser_S3::alloc_obj(const char *el)
{
  XMLObj * obj = NULL;
  // 根节点负责检查 Owner 与 AccessControlList 是否齐备。
  if (strcmp(el, "AccessControlPolicy") == 0) {
    obj = new RGWAccessControlPolicy_S3();
  // 所有者节点收集 ID 和可选名称。
  } else if (strcmp(el, "Owner") == 0) {
    obj = new ACLOwner_S3();
  // 列表节点容纳零个或多个 Grant。
  } else if (strcmp(el, "AccessControlList") == 0) {
    obj = new RGWAccessControlList_S3();
  // 所有者与受让者的 ID 共用文本节点。
  } else if (strcmp(el, "ID") == 0) {
    obj = new ACLID_S3();
  // 显示名独立于身份标识，按元素名分配专用节点。
  } else if (strcmp(el, "DisplayName") == 0) {
    obj = new ACLDisplayName_S3();
  // 每个 Grant 在闭合时关联受让者与权限。
  } else if (strcmp(el, "Grant") == 0) {
    obj = new ACLGrant_S3();
  // Grantee 保存类型属性以及各类标识子节点。
  } else if (strcmp(el, "Grantee") == 0) {
    obj = new ACLGrantee_S3();
  // 权限节点闭合时会拒绝未知名称。
  } else if (strcmp(el, "Permission") == 0) {
    obj = new ACLPermission_S3();
  // 组地址先保存原文，稍后再匹配预定义组。
  } else if (strcmp(el, "URI") == 0) {
    obj = new ACLURI_S3();
  // 邮箱由节点收集，驱动查询留给授权转换阶段。
  } else if (strcmp(el, "EmailAddress") == 0) {
    obj = new ACLEmail_S3();
  }

  // 未命中时由基类创建通用 XMLObj，分配器本身不拒绝未知元素。
  return obj;
}

namespace rgw::s3 {

// 把 S3 组地址精确映射到内部组枚举。
ACLGroupTypeEnum acl_uri_to_group(std::string_view uri)
{
  // 公开组允许匿名成员，匹配时保留完整地址的大小写。
  if (uri == rgw_uri_all_users)
    return ACL_GROUP_ALL_USERS;
  // 已认证组有单独的枚举，不能扩大为公开组。
  else if (uri == rgw_uri_auth_users)
    return ACL_GROUP_AUTHENTICATED_USERS;

  // 返回未匹配标记，由调用路径决定如何报告无效地址。
  return ACL_GROUP_NONE;
}

// 为可表示的组填写 S3 地址，并用返回值指示是否成功。
bool acl_group_to_uri(ACLGroupTypeEnum group, std::string& uri)
{
  switch (group) {
  // 所有用户组写入公开组地址。
  case ACL_GROUP_ALL_USERS:
    uri = rgw_uri_all_users;
    return true;
  // 已认证用户组只写对应的受限组地址。
  case ACL_GROUP_AUTHENTICATED_USERS:
    uri = rgw_uri_auth_users;
    return true;
  // 失败时保留原字符串，调用者需检查返回值才能确认地址有效。
  default:
    return false;
  }
}

// 从完整的策略文档构建内存 ACL，实际属性更新由调用者完成。
int parse_policy(const DoutPrefixProvider* dpp, optional_yield y,
                 rgw::sal::Driver* driver, std::string_view document,
                 RGWAccessControlPolicy& policy, std::string& err_msg)
{
  // 局部解析器持有整棵 XML 树，所有节点指针只在本次调用中借用。
  RGWACLXMLParser_S3 parser(dpp->get_cct());
  // 初始化失败时尚未读取文档，直接返回非法参数。
  if (!parser.init()) {
    return -EINVAL;
  }
  // 按字节长度传入完整文档，末参数表示最后一段，语法或节点校验失败均终止。
  if (!parser.parse(document.data(), document.size(), 1)) {
    return -EINVAL;
  }

  // 从顶层查找策略根，合法的其他 XML 文档也不能用作 ACL。
  const auto xml_root = static_cast<RGWAccessControlPolicy_S3*>(
      parser.find_first("AccessControlPolicy"));
  // 没有匹配的根时给请求层补充缺失元素的说明。
  if (!xml_root) {
    err_msg = "Missing element AccessControlPolicy";
    return -EINVAL;
  }

  // 后续只使用根下首个 Owner。
  const auto xml_owner = static_cast<ACLOwner_S3*>(
      xml_root->find_first("Owner"));
  // 在读取 ID 前再次检查节点，缺失时不修改输出策略。
  if (!xml_owner) {
    err_msg = "Missing element Owner";
    return -EINVAL;
  }

  // 从这里开始直接更新调用者的策略，后续失败不会自动还原。
  ACLOwner& owner = policy.get_owner();
  // 先解析身份类别，再按类别读取对应的存储记录。
  owner.id = parse_owner(xml_owner->id);

  // owner must exist
  // 即使 XML 提供了显示名，也要先确认所有者身份能被加载。
  int r = read_owner_display_name(dpp, y, driver, owner.id, owner.display_name);
  // 所有者查询出错统一转为无效 ID，停止添加授权。
  if (r < 0) {
    ldpp_dout(dpp, 10) << "acl owner " << owner.id << " does not exist" << dendl;
    err_msg = "Invalid Owner ID";
    return -EINVAL;
  }
  // 请求给出的非空所有者名称优先，空名称保留驱动查询结果。
  if (!xml_owner->display_name.empty()) {
    owner.display_name = xml_owner->display_name;
  }

  // 在列表子树内查找授权，避免把其他层级的 Grant 计入策略。
  const auto xml_acl = static_cast<ACLOwner_S3*>(
      xml_root->find_first("AccessControlList"));
  // 缺少列表直接报错，存在但没有条目则允许继续。
  if (!xml_acl) {
    err_msg = "Missing element AccessControlList";
    return -EINVAL;
  }

  // iterate parsed grants
  // 仅遍历列表下名称匹配的 Grant，空列表的首项为空。
  XMLObjIter iter = xml_acl->find("Grant");
  ACLGrant_S3* xml_grant = static_cast<ACLGrant_S3*>(iter.get_next());
  // 每轮独立解析一条身份和权限，遇到首个错误就停止。
  while (xml_grant) {
    ACLGrant grant;
    // 在解析树仍存活时读取权限并通过驱动核验受让者。
    r = resolve_grant(dpp, y, driver, *xml_grant, grant, err_msg);
    // 保留具体的授权错误，先前已加入的记录不会撤回。
    if (r < 0) {
      return r;
    }
    // 将成功转换的条目复制进策略，同时更新权限汇总。
    policy.get_acl().add_grant(grant);
    // 推进到下一条同名节点，耗尽后返回成功。
    xml_grant = static_cast<ACLGrant_S3*>(iter.get_next());
  }

  // 到这里仅完成策略构造，所有者变更限制和授权条数仍由调用者检查。
  return 0;
}

// 将策略按 S3 格式写入调用者提供的输出流。
void write_policy_xml(const RGWAccessControlPolicy& policy,
                      std::ostream& out)
{
  // 复用根节点输出逻辑，内部属性的二进制编码另由策略对象完成。
  to_xml(policy, out);
}

// 根据请求身份和桶所有权模式决定策略所有者，再展开预设授权。
int create_canned_acl(const ACLOwner& owner,
                      const ACLOwner& bucket_owner,
                      ObjectOwnership object_ownership,
                      const std::string& canned_acl,
                      RGWAccessControlPolicy& policy,
                      std::string& error_message)
{
  // 匿名请求先把策略所有者设为桶所有者。
  if (owner.id == parse_owner("anonymous")) {
    policy.set_owner(bucket_owner);
  // 其他请求先采用传入身份，随后可能被桶的所有权模式覆盖。
  } else {
    policy.set_owner(owner);
  }

  // special handling for BucketOwnerEnforced/Preferred
  // 强制桶所有权时先检查请求能否使用该预设。
  if (object_ownership == ObjectOwnership::BucketOwnerEnforced) {
    // only supports bucket-owner-full-control
    // 除空预设和桶所有者完全控制外均拒绝，尚未向列表追加授权。
    if (canned_acl != "" && canned_acl != "bucket-owner-full-control") {
      error_message = "Cannot set ACLs when ObjectOwnership is BucketOwnerEnforced.";
      return -ERR_ACLS_NOT_SUPPORTED;
    }
    // 通过限制后，策略所有者统一改为桶所有者。
    policy.set_owner(bucket_owner);
  // 优先桶所有权模式仍允许其他预设保留初始所有者。
  } else if (object_ownership == ObjectOwnership::BucketOwnerPreferred) {
    // prefer bucket owner only for bucket-owner-full-control
    // 仅指定桶所有者完全控制时才按此模式改写所有者。
    if (canned_acl == "bucket-owner-full-control") {
      policy.set_owner(bucket_owner);
    }
  }

  // 展开时继续传原始 owner，基础授权的受让者可能与策略所有者不同。
  return create_canned(owner, bucket_owner, canned_acl, policy.get_acl());
}

// 从全部显式授权头构造策略，调用方已排除与预设 ACL 混用的请求。
int create_policy_from_headers(const DoutPrefixProvider* dpp,
                               optional_yield y,
                               rgw::sal::Driver* driver,
                               const ACLOwner& owner,
                               const RGWEnv& env,
                               RGWAccessControlPolicy& policy)
{
  // 先记录传入的所有者，显式授权路径不会自动补一条完全控制。
  policy.set_owner(owner);
  // 后续各权限头共同向策略内的同一列表追加记录。
  auto& acl = policy.get_acl();

  // 依次处理非零掩码的表项，遇到表尾标记结束。
  for (const s3_acl_header* p = acl_header_perms; p->rgw_perm; p++) {
    // 每个头可能贡献多条授权，缺失该头时继续下一项。
    int r = parse_acl_header(dpp, y, driver, env, p, acl);
    // 失败即停止，不再解析后续头，也不清除之前已写入的记录。
    if (r < 0) {
      return r;
    }
  }

  // 所有头都处理成功时返回零，实际存储仍由请求操作负责。
  return 0;
}

} // namespace rgw::s3
