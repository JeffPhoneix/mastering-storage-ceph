// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <cstring>
#include <iostream>
#include <regex>
#include <sstream>
#include <utility>

#include <fmt/ranges.h>
#include <fmt/std.h>


#include <arpa/inet.h>

#include <experimental/iterator>

#include "rapidjson/reader.h"

#include "rgw_auth.h"
#include "rgw_iam_policy.h"
#include "rgw_oidc_provider.h"

#include "common/ceph_time_fmt.h"

inline constexpr int dout_subsys = ceph_subsys_rgw;

using std::dec;
using std::hex;
using std::int64_t;
using std::size_t;
using std::string;
using std::stringstream;
using std::ostream;
using std::uint16_t;
using std::uint64_t;

using boost::container::flat_set;
using std::regex;
using std::regex_match;
using std::smatch;

using rapidjson::BaseReaderHandler;
using rapidjson::UTF8;
using rapidjson::SizeType;
using rapidjson::Reader;
using rapidjson::kParseCommentsFlag;
using rapidjson::kParseNumbersAsStringsFlag;
using rapidjson::StringStream;

using rgw::auth::Principal;

using namespace std::literals;

template<typename T>
struct fmt::formatter<boost::optional<const T&>> : fmt::formatter<T> {
  template<typename FormatContext>
  auto format(const boost::optional<const T&>& opt, FormatContext& ctx) const {
    if (opt) {
      return fmt::formatter<T>::format(*opt, ctx);
    }
    return fmt::format_to(ctx.out(), "--");
  }
};

namespace rgw {
namespace IAM {
#include "rgw_iam_policy_keywords.frag.cc"

// 每个动作名称显式关联位图下标，表中排列顺序无需等同于枚举顺序。
struct actpair {
  // 策略中的动作模式与包含服务前缀的完整名称匹配。
  const char* name;
  // 保存动作编号，使用时直接索引位图。
  const uint64_t bit;
};

// 解析器扫描这张表展开模式，一个模式可以同时选中多个具体动作。
static const actpair actpairs[] =
{{ "s3:AbortMultipartUpload", s3AbortMultipartUpload },
 { "s3:CreateBucket", s3CreateBucket },
 { "s3:DeleteBucketPolicy", s3DeleteBucketPolicy },
 { "s3:DeleteBucket", s3DeleteBucket },
 { "s3:DeleteBucketWebsite", s3DeleteBucketWebsite },
 { "s3:DeleteObject", s3DeleteObject },
 { "s3:DeleteObjectVersion", s3DeleteObjectVersion },
 { "s3:DeleteObjectTagging", s3DeleteObjectTagging },
 { "s3:DeleteObjectVersionTagging", s3DeleteObjectVersionTagging },
 { "s3:DeleteBucketPublicAccessBlock", s3DeleteBucketPublicAccessBlock},
 { "s3:DeletePublicAccessBlock", s3DeletePublicAccessBlock},
 { "s3:DeleteReplicationConfiguration", s3DeleteReplicationConfiguration },
 { "s3:GetAccelerateConfiguration", s3GetAccelerateConfiguration },
 { "s3:GetBucketAcl", s3GetBucketAcl },
 { "s3:GetBucketCORS", s3GetBucketCORS },
 { "s3:GetBucketEncryption", s3GetBucketEncryption },
 { "s3:GetBucketLocation", s3GetBucketLocation },
 { "s3:GetBucketLogging", s3GetBucketLogging },
 { "s3:GetBucketNotification", s3GetBucketNotification },
 { "s3:GetBucketOwnershipControls", s3GetBucketOwnershipControls },
 { "s3:GetBucketPolicy", s3GetBucketPolicy },
 { "s3:GetBucketPolicyStatus", s3GetBucketPolicyStatus },
 { "s3:GetBucketPublicAccessBlock", s3GetBucketPublicAccessBlock },
 { "s3:GetBucketRequestPayment", s3GetBucketRequestPayment },
 { "s3:GetBucketTagging", s3GetBucketTagging },
 { "s3:GetBucketVersioning", s3GetBucketVersioning },
 { "s3:GetBucketWebsite", s3GetBucketWebsite },
 { "s3:GetLifecycleConfiguration", s3GetLifecycleConfiguration },
 { "s3:GetBucketObjectLockConfiguration", s3GetBucketObjectLockConfiguration },
 { "s3:GetPublicAccessBlock", s3GetPublicAccessBlock },
 { "s3:GetObjectAcl", s3GetObjectAcl },
 { "s3:GetObject", s3GetObject },
 { "s3:GetObjectAttributes", s3GetObjectAttributes },
 { "s3:GetObjectVersionAttributes", s3GetObjectVersionAttributes },
 { "s3:GetObjectTorrent", s3GetObjectTorrent },
 { "s3:GetObjectVersionAcl", s3GetObjectVersionAcl },
 { "s3:GetObjectVersion", s3GetObjectVersion },
 { "s3:GetObjectVersionTorrent", s3GetObjectVersionTorrent },
 { "s3:GetObjectTagging", s3GetObjectTagging },
 { "s3:GetObjectVersionTagging", s3GetObjectVersionTagging},
 { "s3:GetObjectRetention", s3GetObjectRetention},
 { "s3:GetObjectLegalHold", s3GetObjectLegalHold},
 { "s3:GetReplicationConfiguration", s3GetReplicationConfiguration },
 { "s3:ListAllMyBuckets", s3ListAllMyBuckets },
 { "s3:ListBucketMultipartUploads", s3ListBucketMultipartUploads },
 { "s3:ListBucket", s3ListBucket },
 { "s3:ListBucketVersions", s3ListBucketVersions },
 { "s3:ListMultipartUploadParts", s3ListMultipartUploadParts },
 { "s3:PutAccelerateConfiguration", s3PutAccelerateConfiguration },
 { "s3:PutBucketAcl", s3PutBucketAcl },
 { "s3:PutBucketCORS", s3PutBucketCORS },
 { "s3:PutBucketEncryption", s3PutBucketEncryption },
 { "s3:PutBucketLogging", s3PutBucketLogging },
 { "s3:PostBucketLogging", s3PostBucketLogging },
 { "s3:PutBucketNotification", s3PutBucketNotification },
 { "s3:PutBucketOwnershipControls", s3PutBucketOwnershipControls },
 { "s3:PutBucketPolicy", s3PutBucketPolicy },
 { "s3:PutBucketRequestPayment", s3PutBucketRequestPayment },
 { "s3:PutBucketTagging", s3PutBucketTagging },
 { "s3:PutBucketVersioning", s3PutBucketVersioning },
 { "s3:PutBucketWebsite", s3PutBucketWebsite },
 { "s3:PutLifecycleConfiguration", s3PutLifecycleConfiguration },
 { "s3:PutBucketObjectLockConfiguration", s3PutBucketObjectLockConfiguration },
 { "s3:PutObjectAcl",  s3PutObjectAcl },
 { "s3:PutObject", s3PutObject },
 { "s3:PutObjectVersionAcl", s3PutObjectVersionAcl },
 { "s3:PutObjectTagging", s3PutObjectTagging },
 { "s3:PutObjectVersionTagging", s3PutObjectVersionTagging },
 { "s3:PutObjectRetention", s3PutObjectRetention },
 { "s3:PutObjectLegalHold", s3PutObjectLegalHold },
 { "s3:BypassGovernanceRetention", s3BypassGovernanceRetention },
 { "s3:PutBucketPublicAccessBlock", s3PutBucketPublicAccessBlock },
 { "s3:PutPublicAccessBlock", s3PutPublicAccessBlock },
 { "s3:PutReplicationConfiguration", s3PutReplicationConfiguration },
 { "s3:RestoreObject", s3RestoreObject },
 { "s3:DescribeJob", s3DescribeJob },
 { "s3:ReplicateDelete", s3ReplicateDelete },
 { "s3:ReplicateObject", s3ReplicateObject },
 { "s3:ReplicateTags", s3ReplicateTags },
 { "s3:GetObjectVersionForReplication", s3GetObjectVersionForReplication },
 { "s3:PutAccountPublicAccessBlock", s3PutAccountPublicAccessBlock },
 { "s3:GetAccountPublicAccessBlock", s3GetAccountPublicAccessBlock },
 { "s3-object-lambda:GetObject", s3objectlambdaGetObject },
 { "s3-object-lambda:ListBucket", s3objectlambdaListBucket },
 { "iam:PutUserPolicy", iamPutUserPolicy },
 { "iam:GetUserPolicy", iamGetUserPolicy },
 { "iam:DeleteUserPolicy", iamDeleteUserPolicy },
 { "iam:ListUserPolicies", iamListUserPolicies },
 { "iam:AttachUserPolicy", iamAttachUserPolicy },
 { "iam:DetachUserPolicy", iamDetachUserPolicy },
 { "iam:ListAttachedUserPolicies", iamListAttachedUserPolicies },
 { "iam:CreateRole", iamCreateRole},
 { "iam:DeleteRole", iamDeleteRole},
 { "iam:GetRole", iamGetRole},
 { "iam:ModifyRoleTrustPolicy", iamModifyRoleTrustPolicy},
 { "iam:ListRoles", iamListRoles},
 { "iam:PutRolePolicy", iamPutRolePolicy},
 { "iam:GetRolePolicy", iamGetRolePolicy},
 { "iam:ListRolePolicies", iamListRolePolicies},
 { "iam:DeleteRolePolicy", iamDeleteRolePolicy},
 { "iam:AttachRolePolicy", iamAttachRolePolicy },
 { "iam:DetachRolePolicy", iamDetachRolePolicy },
 { "iam:ListAttachedRolePolicies", iamListAttachedRolePolicies },
 { "iam:CreateOIDCProvider", iamCreateOIDCProvider},
 { "iam:DeleteOIDCProvider", iamDeleteOIDCProvider},
 { "iam:GetOIDCProvider", iamGetOIDCProvider},
 { "iam:ListOIDCProviders", iamListOIDCProviders},
 { "iam:AddClientIdToOIDCProvider", iamAddClientIdToOIDCProvider},
 { "iam:RemoveClientIdFromOIDCProvider", iamRemoveClientIdFromOIDCProvider},
 { "iam:UpdateOIDCProviderThumbprint", iamUpdateOIDCProviderThumbprint},
 { "iam:TagRole", iamTagRole},
 { "iam:ListRoleTags", iamListRoleTags},
 { "iam:UntagRole", iamUntagRole},
 { "iam:UpdateRole", iamUpdateRole},
 { "iam:CreateUser", iamCreateUser},
 { "iam:GetUser", iamGetUser},
 { "iam:UpdateUser", iamUpdateUser},
 { "iam:DeleteUser", iamDeleteUser},
 { "iam:ListUsers", iamListUsers},
 { "iam:CreateAccessKey", iamCreateAccessKey},
 { "iam:UpdateAccessKey", iamUpdateAccessKey},
 { "iam:DeleteAccessKey", iamDeleteAccessKey},
 { "iam:ListAccessKeys", iamListAccessKeys},
 { "iam:CreateGroup", iamCreateGroup},
 { "iam:GetGroup", iamGetGroup},
 { "iam:UpdateGroup", iamUpdateGroup},
 { "iam:DeleteGroup", iamDeleteGroup},
 { "iam:ListGroups", iamListGroups},
 { "iam:AddUserToGroup", iamAddUserToGroup},
 { "iam:RemoveUserFromGroup", iamRemoveUserFromGroup},
 { "iam:ListGroupsForUser", iamListGroupsForUser},
 { "iam:PutGroupPolicy", iamPutGroupPolicy },
 { "iam:GetGroupPolicy", iamGetGroupPolicy },
 { "iam:ListGroupPolicies", iamListGroupPolicies },
 { "iam:DeleteGroupPolicy", iamDeleteGroupPolicy },
 { "iam:AttachGroupPolicy", iamAttachGroupPolicy },
 { "iam:DetachGroupPolicy", iamDetachGroupPolicy },
 { "iam:ListAttachedGroupPolicies", iamListAttachedGroupPolicies },
 { "iam:GenerateCredentialReport", iamGenerateCredentialReport},
 { "iam:GenerateServiceLastAccessedDetails", iamGenerateServiceLastAccessedDetails},
 { "iam:SimulateCustomPolicy", iamSimulateCustomPolicy},
 { "iam:SimulatePrincipalPolicy", iamSimulatePrincipalPolicy},
 { "iam:GetAccountSummary", iamGetAccountSummary},
 { "sts:AssumeRole", stsAssumeRole},
 { "sts:AssumeRoleWithWebIdentity", stsAssumeRoleWithWebIdentity},
 { "sts:GetSessionToken", stsGetSessionToken},
 { "sts:TagSession", stsTagSession},
 { "sns:GetTopicAttributes", snsGetTopicAttributes},
 { "sns:DeleteTopic", snsDeleteTopic},
 { "sns:Publish", snsPublish},
 { "sns:SetTopicAttributes", snsSetTopicAttributes},
 { "sns:CreateTopic", snsCreateTopic},
 { "sns:ListTopics", snsListTopics},
 { "organizations:DescribeAccount", organizationsDescribeAccount},
 { "organizations:DescribeOrganization", organizationsDescribeOrganization},
 { "organizations:DescribeOrganizationalUnit", organizationsDescribeOrganizationalUnit},
 { "organizations:DescribePolicy", organizationsDescribePolicy},
 { "organizations:ListChildren", organizationsListChildren},
 { "organizations:ListParents", organizationsListParents},
 { "organizations:ListPoliciesForTarget", organizationsListPoliciesForTarget},
 { "organizations:ListRoots", organizationsListRoots},
 { "organizations:ListPolicies", organizationsListPolicies},
 { "organizations:ListTargetsForPolicy", organizationsListTargetsForPolicy},
 { "s3vectors:CreateIndex", s3vectorsCreateIndex},
 { "s3vectors:CreateVectorBucket", s3vectorsCreateVectorBucket},
 { "s3vectors:DeleteIndex", s3vectorsDeleteIndex},
 { "s3vectors:DeleteVectorBucket", s3vectorsDeleteVectorBucket},
 { "s3vectors:DeleteVectorBucketPolicy", s3vectorsDeleteVectorBucketPolicy},
 { "s3vectors:DeleteVectors", s3vectorsDeleteVectors},
 { "s3vectors:GetIndex", s3vectorsGetIndex},
 { "s3vectors:GetIndexStats", s3vectorsGetIndexStats},
 { "s3vectors:GetVectorBucket", s3vectorsGetVectorBucket},
 { "s3vectors:GetVectorBucketPolicy", s3vectorsGetVectorBucketPolicy},
 { "s3vectors:GetVectors", s3vectorsGetVectors},
 { "s3vectors:ListIndexes", s3vectorsListIndexes},
 { "s3vectors:ListVectorBuckets", s3vectorsListVectorBuckets},
 { "s3vectors:ListVectors", s3vectorsListVectors},
 { "s3vectors:PutVectorBucketPolicy", s3vectorsPutVectorBucketPolicy},
 { "s3vectors:PutVectors", s3vectorsPutVectors},
 { "s3vectors:QueryVectors", s3vectorsQueryVectors},
};

namespace {
const char* condop_string(const TokenID t) {
  switch (t) {
  case TokenID::StringEquals:
    return "StringEquals";

  case TokenID::StringNotEquals:
    return "StringNotEquals";

  case TokenID::StringEqualsIgnoreCase:
    return "StringEqualsIgnoreCase";

  case TokenID::StringNotEqualsIgnoreCase:
    return "StringNotEqualsIgnoreCase";

  case TokenID::StringLike:
    return "StringLike";

  case TokenID::StringNotLike:
    return "StringNotLike";

  // Numeric!
  case TokenID::NumericEquals:
    return "NumericEquals";

  case TokenID::NumericNotEquals:
    return "NumericNotEquals";

  case TokenID::NumericLessThan:
    return "NumericLessThan";

  case TokenID::NumericLessThanEquals:
    return "NumericLessThanEquals";

  case TokenID::NumericGreaterThan:
    return "NumericGreaterThan";

  case TokenID::NumericGreaterThanEquals:
    return "NumericGreaterThanEquals";

  case TokenID::DateEquals:
    return "DateEquals";

  case TokenID::DateNotEquals:
    return "DateNotEquals";

  case TokenID::DateLessThan:
    return "DateLessThan";

  case TokenID::DateLessThanEquals:
    return "DateLessThanEquals";

  case TokenID::DateGreaterThan:
    return "DateGreaterThan";

  case TokenID::DateGreaterThanEquals:
    return "DateGreaterThanEquals";

  case TokenID::Bool:
    return "Bool";

  case TokenID::BinaryEquals:
    return "BinaryEquals";

  case TokenID::IpAddress:
    return "IpAddress";

  case TokenID::NotIpAddress:
    return "NotIpAddress";

  case TokenID::ArnEquals:
    return "ArnEquals";

  case TokenID::ArnNotEquals:
    return "ArnNotEquals";

  case TokenID::ArnLike:
    return "ArnLike";

  case TokenID::ArnNotLike:
    return "ArnNotLike";

  case TokenID::Null:
    return "Null";

  default:
    return "InvalidConditionOperator";
  }
}
}

template <typename T>
inline std::ostream&
operator<<(std::ostream& out, const boost::optional<T>& t)
{
  if (!t)
    out << "--";
  else
    out << ' ' << *t;
  return out;
}

struct PolicyParser;

// 用合成根节点接收策略对象，使顶层成员也能按父节点校验。
const Keyword top[1]{{"<Top>", TokenKind::pseudo, TokenID::Top, 0, false,
			false}};
// 动态条件名共用一个可接收数组的节点，实际名称存在条件对象里。
const Keyword cond_key[1]{{"<Condition Key>", TokenKind::cond_key,
			     TokenID::CondKey, 0, true, false}};

namespace {
// 按主体类型解释策略值，失败返回空值，由上层决定拒绝整份策略还是忽略该项。
boost::optional<Principal>
parse_principal_(const struct Keyword* w, std::string&& s,
                 string* errmsg) {
  // 这里仅将 AWS 类型下完整的星号识别为通配主体。
  if ((w->id == TokenID::AWS) && (s == "*")) {
    // Wildcard!
    return Principal::wildcard();
  // 规范用户类型虽能通过关键字查表，但目前不能生成可匹配主体。
  } else if (w->id == TokenID::CanonicalUser) {
    // Do nothing for now.
    // 允许调用方只取成败而不接收错误文本。
    if (errmsg)
      *errmsg = "RGW does not support canonical users.";
    return boost::none;
  // 两类主体都先尝试 ARN，只有解析失败才尝试裸名称。
  } else if (w->id == TokenID::AWS || w->id == TokenID::Federated) {
    // AWS and Federated ARNs
    if (auto a = ARN::parse(s)) {
      // 根资源代表整个账户，匹配依据取自 ARN 的账户段。
      if (a->resource == "root") {
	return Principal::account(std::move(a->account));
      }

      // 只在第一个斜杠处分割类型，保留路径及会话名中的后续斜杠。
      static const char rx_str[] = "([^/]*)/(.*)";
      static const regex rx(rx_str, sizeof(rx_str) - 1,
			    std::regex_constants::ECMAScript |
			    std::regex_constants::optimize);
      smatch match;
      // 完整资源串必须同时给出类型分隔符和可捕获的后缀。
      if (regex_match(a->resource, match, rx) && match.size() == 3) {
	// 用户名连同可能的路径一起交给身份实现匹配。
	if (match[1] == "user") {
	  return Principal::user(std::move(a->account),
				 match[2]);
	}

	// 普通角色保留角色路径，与带会话名的临时主体区分。
	if (match[1] == "role") {
	  return Principal::role(std::move(a->account),
				 match[2]);
	}

        // 提供者 ARN 使用其中的账户限定提供者名称。
        if (match[1] == "oidc-provider") {
                return Principal::oidc_provider(std::move(a->account), std::move(match[2]));
        }
	// 代入角色时保留角色名之后的会话部分。
	if (match[1] == "assumed-role") {
	  return Principal::assumed_role(std::move(a->account), match[2]);
	}
      }
    // 只有联合主体的裸地址才按全局提供者解释，AWS 下的点号仍可属于账户名。
    } else if (w->id == TokenID::Federated &&
               (s.find('/') != string::npos || s.find('.') != string::npos)) {
      // bare URL like "example.com" or "localhost:8080/auth/realms/myrealm"
      // used for global OIDC providers in trust policies. Restricted to
      // Principal.Federated so bare account/tenant names under Principal.AWS
      // (which may contain a '.') keep matching as accounts.
      return Principal::oidc_provider(std::string{global_oidc_id}, std::string{s});
    // 裸账户不能含冒号或斜杠，避免把未解析的结构化标识直接视为账户。
    } else if (std::none_of(s.begin(), s.end(),
           [](const char& c) {
       return (c == ':') || (c == '/');
           })) {
      // Since tenants are simply prefixes, there's no really good
      // way to see if one exists or not. So we return the thing and
      // let them try to match against it.
      return Principal::account(std::move(s));
    }
    // 这里写入的格式说明在继续落到函数末尾时还会被通用错误覆盖。
    if (errmsg)
      *errmsg =
	fmt::format(
	  "`{}` is not a supported AWS or Federated ARN. Supported ARNs are "
	  "forms like: "
	  "`arn:aws:iam::tenant:root` or a bare tenant name for a tenant, "
	  "`arn:aws:iam::tenant:role/role-name` for a role, "
	  "`arn:aws:sts::tenant:assumed-role/role-name/role-session-name` "
	  "for an assumed role, "
	  "`arn:aws:iam::tenant:user/user-name` for a user, "
	  "`arn:aws:iam::tenant:oidc-provider/idp-url` for OIDC.", s);
  // 服务主体直接保存服务名称，无需拆分 ARN。
  } else if (w->id == TokenID::Service) {
      return Principal::service(std::move(s));
  }

  // 未返回有效主体的路径在此统一填写类型错误。
  if (errmsg)
    *errmsg = fmt::format("RGW does not support principals of type `{}`.",
			  w->name);
  return boost::none;
}
}

// 解析栈每层跟踪一个关键字的值，数组元素共用这一层。
struct ParseState {
  // 借用本轮解析器以写入策略、更新去重位和报告错误。
  PolicyParser* pp;
  // 指向当前关键字描述，决定值允许的形态和所属语法层次。
  const Keyword* w;

  // 数组打开后保留当前层，直到收到对应的结束事件。
  bool arraying = false;
  // 对象尚未闭合时不能再次在同一层开启对象或关闭外层数组。
  bool objecting = false;
  // 操作符层暂存后缀，创建其下每个条件时复制。
  bool cond_ifexists = false;

  // 数组中的对象结束后清除本条语句占用的关键字位。
  void reset();

  // 将回调拒绝输入的原因交给策略构造函数。
  void annotate(std::string&& a);

  // 用栈顶主体类型解释当前字符串。
  boost::optional<Principal> parse_principal(string&& s, string* errmsg);

  // 新层绑定所属解析器和关键字，容器状态从关闭开始。
  ParseState(PolicyParser* pp, const Keyword* w)
    : pp(pp), w(w) {}

  // 检查当前键能否引入对象，语句对象还会获得独立存储。
  bool obj_start();

  // 闭合对象后按是否处于数组中决定弹栈或复用。
  bool obj_end();

  // 只有关键字允许数组且本层尚未进入数组时才接受开始事件。
  bool array_start() {
    if (w->arrayable && !arraying) {
      // 标记后，标量回调不会在首项结束时弹出该层。
      arraying = true;
      return true;
    }
    // 不支持的数组或同层嵌套数组都会终止解析。
    annotate(fmt::format("`{}` does not take array.",
			 w->name));
    return false;
  }

  // 数组必须等内部对象闭合后才能出栈。
  bool array_end();

  // 根据父节点和输入键决定下一层的语法角色。
  bool key(const char* s, size_t l);
  // 将当前字符串按所属关键字写到策略或最近一条语句。
  bool do_string(CephContext* cct, const char* s, size_t l);
  // 数字文本只允许作为条件参数。
  bool number(const char* str, size_t l);
};

// If this confuses you, look up the Curiously Recurring Template Pattern
// 读取器同步派发策略事件，任一回调返回假就停止构造。
struct PolicyParser : public BaseReaderHandler<UTF8<>, PolicyParser> {
  // 由关键字表查出固定名称的类别及可接受的值形态。
  keyword_hash tokens;
  // 栈顶接收下一个事件，进入子键时压栈，值完成后回到父层。
  std::vector<ParseState> s;
  // 用于记录兼容读取时忽略的无效主体。
  CephContext* cct;
  // 空指针关闭资源账户限制，指向空字符串仍代表指定了租户。
  const string* tenant = nullptr;
  // 直接填充正在构造的策略，不另外保存一棵 JSON 树。
  Policy& policy;
  // 收集每条语句结束时需要释放的去重位，顶层键不在其中。
  uint32_t v = 0;

  // 为真时主体转换失败会中止解析，为假时跳过该主体。
  const bool reject_invalid_principals;

  // 已见键位图同时记录全局键和当前语句内的局部键。
  uint32_t seen = 0;

  // 回调主动停止时用最近写入的说明解释终止原因。
  std::string annotation{"No error?"};

  // 为需要查重的关键字分配独立位，正向和排除键不会相互占位。
  uint32_t dex(TokenID in) const {
    switch (in) {
    case TokenID::Version:
      return 0x1;
    case TokenID::Id:
      return 0x2;
    case TokenID::Statement:
      return 0x4;
    // 从语句标识开始的局部位可随数组元素结束而清除。
    case TokenID::Sid:
      return 0x8;
    case TokenID::Effect:
      return 0x10;
    case TokenID::Principal:
      return 0x20;
    case TokenID::NotPrincipal:
      return 0x40;
    case TokenID::Action:
      return 0x80;
    case TokenID::NotAction:
      return 0x100;
    case TokenID::Resource:
      return 0x200;
    case TokenID::NotResource:
      return 0x400;
    case TokenID::Condition:
      return 0x800;
    // 主体类型也参与本条语句的重复键检查。
    case TokenID::AWS:
      return 0x1000;
    case TokenID::Federated:
      return 0x2000;
    case TokenID::Service:
      return 0x4000;
    case TokenID::CanonicalUser:
      return 0x8000;
    default:
      // 只有预先分配过位的键才能走查重路径。
      ceph_abort();
    }
  }
  // 在压入新键前检查它是否已被当前作用域占用。
  bool test(TokenID in) {
    return seen & dex(in);
  }
  // 先登记到已见集合，再为局部键登记清除范围。
  void set(TokenID in) {
    seen |= dex(in);
    // 版本、策略标识和语句入口在整个文档中只登记一次。
    if (dex(in) & (dex(TokenID::Sid) | dex(TokenID::Effect) |
		   dex(TokenID::Principal) | dex(TokenID::NotPrincipal) |
		   dex(TokenID::Action) | dex(TokenID::NotAction) |
		   dex(TokenID::Resource) | dex(TokenID::NotResource) |
		   dex(TokenID::Condition) | dex(TokenID::AWS) |
		   dex(TokenID::Federated) | dex(TokenID::Service) |
		   dex(TokenID::CanonicalUser))) {
      v |= dex(in);
    }
  }
  // 批量登记时逐键区分顶层位和语句位。
  void set(std::initializer_list<TokenID> l) {
    for (auto in : l) {
      seen |= dex(in);
      // 只将语句成员及主体类型加入可复用的局部掩码。
      if (dex(in) & (dex(TokenID::Sid) | dex(TokenID::Effect) |
		     dex(TokenID::Principal) | dex(TokenID::NotPrincipal) |
		     dex(TokenID::Action) | dex(TokenID::NotAction) |
		     dex(TokenID::Resource) | dex(TokenID::NotResource) |
		     dex(TokenID::Condition) | dex(TokenID::AWS) |
		     dex(TokenID::Federated) | dex(TokenID::Service) |
		     dex(TokenID::CanonicalUser))) {
	v |= dex(in);
      }
    }
  }
  // 单独释放一个键时同步移除它的局部记录。
  void reset(TokenID in) {
    seen &= ~dex(in);
    // 顶层键不属于局部掩码，无需从中清除。
    if (dex(in) & (dex(TokenID::Sid) | dex(TokenID::Effect) |
		   dex(TokenID::Principal) | dex(TokenID::NotPrincipal) |
		   dex(TokenID::Action) | dex(TokenID::NotAction) |
		   dex(TokenID::Resource) | dex(TokenID::NotResource) |
		   dex(TokenID::Condition) | dex(TokenID::AWS) |
		   dex(TokenID::Federated) | dex(TokenID::Service) |
		   dex(TokenID::CanonicalUser))) {
      v &= ~dex(in);
    }
  }
  // 成组释放指定键，保留其他键的重复检查状态。
  void reset(std::initializer_list<TokenID> l) {
    for (auto in : l) {
      seen &= ~dex(in);
      // 局部键还要从下次批量清除的范围移走。
      if (dex(in) & (dex(TokenID::Sid) | dex(TokenID::Effect) |
		     dex(TokenID::Principal) | dex(TokenID::NotPrincipal) |
		     dex(TokenID::Action) | dex(TokenID::NotAction) |
		     dex(TokenID::Resource) | dex(TokenID::NotResource) |
		     dex(TokenID::Condition) | dex(TokenID::AWS) |
		     dex(TokenID::Federated) | dex(TokenID::Service) |
		     dex(TokenID::CanonicalUser))) {
	v &= ~dex(in);
      }
    }
  }
  // 语句数组换项时一次清掉本条语句的全部局部位。
  void reset(uint32_t& v) {
    seen &= ~v;
    // 清空传入的掩码，下一项从空的局部记录开始。
    v = 0;
  }

  // 将租户范围和主体校验模式固定在本次策略构造期间。
  PolicyParser(CephContext* cct, const string* tenant, Policy& policy,
	       bool reject_invalid_principals)
    : cct(cct), tenant(tenant), policy(policy),
      reject_invalid_principals(reject_invalid_principals) {}
  // 栈帧反向指向所属解析器，禁止复制后沿用原指针。
  PolicyParser(const PolicyParser& policy) = delete;

  // 首次对象事件建立根层，后续对象由当前关键字接管。
  bool StartObject() {
    if (s.empty()) {
      s.push_back({this, top});
      // 根对象直接标记为已打开，以便结束事件能正常弹栈。
      s.back().objecting = true;
      return true;
    }

    // 子对象需检查关键字是否允许对象值。
    return s.back().obj_start();
  }
  // 只有仍有活动栈帧时才可尝试闭合对象。
  bool EndObject(SizeType memberCount) {
    if (s.empty()) {
      annotation = "Attempt to end unopened object at top level.";
      return false;
    }
    // 由栈顶判断是否需要为下一条语句保留数组层。
    return s.back().obj_end();
  }
  // 键必须处于已打开的上下文，按回调长度读取名称。
  bool Key(const char* str, SizeType length, bool copy) {
    if (s.empty()) {
      annotation = "Key not allowed at top level.";
      return false;
    }
    // 交给父层判断键是否属于该对象并检查重复。
    return s.back().key(str, length);
  }

  // 顶层不能直接放置字符串，具体字段决定如何保存值。
  bool String(const char* str, SizeType length, bool copy) {
    if (s.empty()) {
      annotation = "String not allowed at top level.";
      return false;
    }
    // 按指定长度消费输入，跨回调保存的内容由策略持有。
    return s.back().do_string(cct, str, length);
  }
  // 数字按原始文本送入，保留精度到条件比较阶段。
  bool RawNumber(const char* str, SizeType length, bool copy) {
    if (s.empty()) {
      annotation = "Number not allowed at top level.";
      return false;
    }

    // 数字是否合法取决于当前层是否为条件键。
    return s.back().number(str, length);
  }
  // 顶层策略必须为对象，数组只能作为允许它的字段值。
  bool StartArray() {
    if (s.empty()) {
      annotation = "Array not allowed at top level.";
      return false;
    }

    // 在字段层记录数组开始，后续各元素继续交给该层。
    return s.back().array_start();
  }
  // 没有对应栈帧时拒绝数组结束事件。
  bool EndArray(SizeType) {
    if (s.empty()) {
      return false;
    }

    // 检查数组与内部对象的闭合顺序后再弹栈。
    return s.back().array_end();
  }

  // 没有专门处理的事件一律终止解析，包括裸布尔值和空值。
  bool Default() {
    return false;
  }
};


// I really despise this misfeature of C++.
//
// 错误说明归解析器持有，构造异常时无需再访问出错的栈帧。
void ParseState::annotate(std::string&& a) {
  pp->annotation = std::move(a);
}

// 结束当前对象，区分独立字段与数组中的一项。
bool ParseState::obj_end() {
  // 只有先收到打开事件，当前层才有对象可结束。
  if (objecting) {
    objecting = false;
    // 独立对象结束即交回父层，数组项结束则保留当前关键字。
    if (!arraying) {
      pp->s.pop_back();
    } else {
      // 允许下一条语句再次使用相同成员名。
      reset();
    }
    return true;
  }
  // 找不到配对的对象开始事件时报告当前关键字。
  annotate(
    fmt::format("Attempt to end unopened object on keyword `{}`.",
		w->name));
  return false;
}

// 先识别条件后缀，再根据关键字种类选择固定成员或动态条件键。
bool ParseState::key(const char* s, size_t l) {
  auto token_len = l;
  bool ifexists = false;
  // 只在条件块下解释操作符后缀，避免误截断普通键名。
  if (w->id == TokenID::Condition && w->kind == TokenKind::statement) {
    static constexpr char IfExists[] = "IfExists";
    // 后缀单独存储，查表只用操作符本名。
    if (boost::algorithm::ends_with(std::string_view{s, l}, IfExists)) {
      ifexists = true;
      // 扣除后缀的实际字节数，字符串终止符不计入长度。
      token_len -= sizeof(IfExists)-1;
    }
  }
  // 使用剥离后缀的长度查找固定关键字。
  auto k = pp->tokens.lookup(s, token_len);

  // 未命中的名称只有处于条件操作符下才能成为动态环境键。
  if (!k) {
    if (w->kind == TokenKind::cond_op) {
      // 压栈可能使当前帧失效，先取出操作符、目标语句和后缀标志。
      auto id = w->id;
      auto& t = pp->policy.statements.back();
      auto c_ife =  cond_ifexists;
      // 新层负责接收值，具体键名按原始长度复制给条件。
      pp->s.emplace_back(pp, cond_key);
      t.conditions.emplace_back(id, s, l, c_ife);
      return true;
    } else {
      // 其他位置的未知键无法确定值的语义，停止读取。
      annotate(fmt::format("Unknown key `{}`.", std::string_view{s, token_len}));
      return false;
    }
  }

  // If the token we're going with belongs within the condition at the
  // top of the stack and we haven't already encountered it, push it
  // on the stack
  // Top
  // 顶层、语句和主体对象分别限制子键类别，三条路径共用去重检查。
  if ((((w->id == TokenID::Top) && (k->kind == TokenKind::top)) ||
       // Statement
       ((w->id == TokenID::Statement) && (k->kind == TokenKind::statement)) ||

       /// Principal
       ((w->id == TokenID::Principal || w->id == TokenID::NotPrincipal) &&
	(k->kind == TokenKind::princ_type))) &&

      // Check that it hasn't been encountered. Note that this
      // conjoins with the run of disjunctions above.
      !pp->test(k->id)) {
    // 登记成功后才建立接收该字段值的栈帧。
    pp->set(k->id);
    pp->s.emplace_back(pp, k);
    return true;
  // 条件操作符走独立分支，不占用普通成员的查重位。
  } else if ((w->id == TokenID::Condition) &&
	     (k->kind == TokenKind::cond_op)) {
    pp->s.emplace_back(pp, k);
    // 把缺键规则写入新层，供该操作符下的条件继承。
    pp->s.back().cond_ifexists = ifexists;
    return true;
  }
  // 已知键重复出现或层次不合法时都在此报错。
  annotate(fmt::format("Token `{}` is not allowed in the context of `{}`.",
		       k->name, w->name));
  return false;
}

// I should just rewrite a few helper functions to use iterators,
// which will make all of this ever so much nicer.
// 取当前主体类型作为解析上下文，父层决定结果写入哪个集合。
boost::optional<Principal> ParseState::parse_principal(string&& s,
						       string* errmsg) {
  return ::rgw::IAM::parse_principal_(w, std::move(s), errmsg);
}

// 将一个字符串值写入对应字段，并在本次回调结束前检查跨字段约束。
bool ParseState::do_string(CephContext* cct, const char* s, size_t l) {
  assert(s);

  // 版本和效果的值也来自关键字表，普通文本仍按原长度保存。
  auto k = pp->tokens.lookup(s, l);
  Policy& p = pp->policy;
  // 分别记录当前字段是否为动作和本次输入是否至少选中一个动作。
  bool is_action = false;
  bool is_valid_action = false;
  // 语句字段始终写入最近打开的对象，顶层版本和标识可以先于它出现。
  Statement* t = p.statements.empty() ? nullptr : &(p.statements.back());
  ceph_assert(t || w->id == TokenID::Version || w->id == TokenID::Id);

  // Top level!
  if (w->id == TokenID::Version) {
    // 只有已登记的版本字面量才能转换为内部版本值。
    if (k && k->kind == TokenKind::version_key) {
      p.version = static_cast<Version>(k->specific);
    } else {
      // 未识别的显式版本不能退回省略版本时的默认值。
      annotate(
	fmt::format("`{}` is not a valid version. Valid versions are "
		    "`2008-10-17` and `2012-10-17`.",
		    std::string_view{s, l}));

      return false;
    }
  } else if (w->id == TokenID::Id) {
    // 策略标识属于整份文档，不依赖当前语句。
    p.id = string(s, l);

    // Statement

  } else if (w->id == TokenID::Sid) {
    // 语句标识只写入最近创建的语句。
    t->sid.emplace(s, l);
  } else if (w->id == TokenID::Effect) {
    // 只接受效果类别的关键字，拒绝把其他保留字当作授权结果。
    if (k && k->kind == TokenKind::effect_key) {
      t->effect = static_cast<Effect>(k->specific);
    } else {
      // 无效效果中止构造，避免沿用语句的默认拒绝值。
      annotate(fmt::format("`{}` is not a valid effect.",
			   std::string_view{s, l}));
      return false;
    }
  } else if (w->id == TokenID::Principal && *s == '*') {
    // 直接字符串形式按首字符识别通配主体。
    t->princ.emplace(Principal::wildcard());
  } else if (w->id == TokenID::NotPrincipal && *s == '*') {
    // 排除字段的通配主体放入优先检查的排除集合。
    t->noprinc.emplace(Principal::wildcard());
  } else if ((w->id == TokenID::Action) ||
	     (w->id == TokenID::NotAction)) {
    // 正向与排除动作共用展开过程，每个输入串独立检查是否有效。
    is_action = true;
    // 首字符为星号即走全量赋值路径，不再扫描其余字符。
    if (*s == '*') {
      is_valid_action = true;
      (w->id == TokenID::Action ?
        t->action = allValue : t->notaction = allValue);
    } else {
      // 逐一尝试具体动作名，不能在首次匹配后停止，因为模式可能覆盖多个动作。
      for (auto& p : actpairs) {
        // 使用动作专用匹配规则，命中时只向对应方向的位图累加。
        if (match_policy(string(s, l), p.name, MATCH_POLICY_ACTION)) {
          is_valid_action = true;
          (w->id == TokenID::Action ? t->action[p.bit] = 1 : t->notaction[p.bit] = 1);
        }
        // 用已累计的全部动作判断服务是否齐全，数组里的多个模式也可共同补齐。
        if ((t->action & s3AllValue) == s3AllValue) {
          t->action[s3All] = 1;
        }
        // 排除集合单独计算汇总位，不能借用正向集合的覆盖范围。
        if ((t->notaction & s3AllValue) == s3AllValue) {
          t->notaction[s3All] = 1;
        }
        // 对象转换服务有独立掩码，普通 S3 的汇总位不能代替它。
        if ((t->action & s3objectlambdaAllValue) == s3objectlambdaAllValue) {
          t->action[s3objectlambdaAll] = 1;
        }
        if ((t->notaction & s3objectlambdaAllValue) == s3objectlambdaAllValue) {
          t->notaction[s3objectlambdaAll] = 1;
        }
        // 分别检查身份管理动作是否已被完整选中或排除。
        if ((t->action & iamAllValue) == iamAllValue) {
          t->action[iamAll] = 1;
        }
        if ((t->notaction & iamAllValue) == iamAllValue) {
          t->notaction[iamAll] = 1;
        }
        // 会话服务的汇总位只取决于其具体动作区间。
        if ((t->action & stsAllValue) == stsAllValue) {
          t->action[stsAll] = 1;
        }
        if ((t->notaction & stsAllValue) == stsAllValue) {
          t->notaction[stsAll] = 1;
        }
        // 主题服务的读写动作都被覆盖后才设置对应汇总位。
        if ((t->action & snsAllValue) == snsAllValue) {
          t->action[snsAll] = 1;
        }
        if ((t->notaction & snsAllValue) == snsAllValue) {
          t->notaction[snsAll] = 1;
        }
        // 组织服务单独汇总，避免其他服务的位影响覆盖判断。
        if ((t->action & organizationsAllValue) == organizationsAllValue) {
          t->action[organizationsAll] = 1;
        }
        if ((t->notaction & organizationsAllValue) == organizationsAllValue) {
          t->notaction[organizationsAll] = 1;
        }
        // 向量服务使用最后一个具体动作区间，正反两侧仍独立检查。
        if ((t->action & s3vectorsAllValue) == s3vectorsAllValue) {
          t->action[s3vectorsAll] = 1;
        }
        if ((t->notaction & s3vectorsAllValue) == s3vectorsAllValue) {
          t->notaction[s3vectorsAll] = 1;
        }
      }
    }
  } else if (w->id == TokenID::Resource || w->id == TokenID::NotResource) {
    // 资源字段允许 ARN 模式，解析后再约束其中的账户段。
    auto a = ARN::parse({s, l}, true);
    // 格式错误直接终止构造，不把无效资源当成未指定资源。
    if (!a) {
      annotate(
	fmt::format("`{}` is not a valid ARN. Resource ARNs should have a "
		    "format like `arn:aws:s3::tenant:resource' or "
		    "`arn:aws:s3:::resource`.",
		    std::string_view{s, l}));
      return false;
    }
    // You can't specify resources for someone ELSE'S account.
    // 未传租户时不限制账户，指定租户时只接受本租户、空账户或通配账户。
    if (a->account.empty() || pp->tenant == nullptr ||
	a->account == *pp->tenant || a->account == "*") {
      // 有租户约束时把省略和通配的账户都收窄为本租户。
      if (pp->tenant && (a->account.empty() || a->account == "*"))
	a->account = *pp->tenant;
      // 规范化后再放入正向或排除资源集合，重复模式只保留一项。
      (w->id == TokenID::Resource ? t->resource : t->notresource)
	.emplace(std::move(*a));
    } else {
      // 显式指定其他租户时拒绝整份策略，错误中保留双方标识。
      annotate(fmt::format("Policy owned by tenant `{}` cannot grant access to "
			   "resource owned by tenant `{}`.",
			   *pp->tenant, a->account));
      return false;
    }
  } else if (w->kind == TokenKind::cond_key) {
    // 仅首字符为美元符的值进入变量语法检查。
    if (l > 0 && *s == '$') {
      if (l >= 2 && *(s+1) == '{') {
        // 首尾定界符均存在才标记整个条件，实际取值推迟到请求求值。
        if (l > 0 && *(s+l-1) == '}') {
          t->conditions.back().isruntime = true;
        } else {
	  // 缺少结束花括号时不能作为普通字面量继续。
	  annotate(fmt::format("Invalid interpolation `{}`.",
			       std::string_view{s, l}));
          return false;
        }
      } else {
	// 美元符后没有起始花括号也会使解析终止。
	annotate(fmt::format("Invalid interpolation `{}`.",
			     std::string_view{s, l}));
        return false;
      }
    }
    // 按输入顺序保留原文，运行时引用依赖最后一项。
    t->conditions.back().vals.emplace_back(s, l);

    // Principals

  } else if (w->kind == TokenKind::princ_type) {
    // 必须有父层才能区分主体和排除主体。
    if (pp->s.size() <= 1) {
      annotate(fmt::format("Principle isn't allowed at top level."));
      return false;
    }
    // 类型键在栈顶，向上一层读取所属的正向或排除字段。
    auto& pri = pp->s[pp->s.size() - 2].w->id == TokenID::Principal ?
      t->princ : t->noprinc;

    string errmsg;
    // 转换成功才插入集合，后续按身份实现的匹配规则查询。
    if (auto o = parse_principal({s, l}, &errmsg)) {
      pri.emplace(std::move(*o));
    } else if (pp->reject_invalid_principals) {
      // 严格模式把无效主体的原因交给解析异常。
      annotate(std::move(errmsg));
      return false;
    } else {
      // 兼容模式仅记录并跳过该项，其余主体仍能参与判断。
      ldout(cct, 0) << "Ignored principle `" << std::string_view{s, l} << "`: "
		    << errmsg << dendl;
    }
  } else {
    // Failure
    // 字符串与当前字段形态不兼容时拒绝输入。
    annotate(fmt::format("`{}` is not valid in the context of `{}`.",
			 std::string_view{s, l}, w->name));
    return false;
  }

  // 单值字段到此结束，数组则保留当前层接收更多元素。
  if (!arraying) {
    pp->s.pop_back();
  }

  // 当前模式一个动作也未选中时，即使数组中已有有效动作也报错。
  if (is_action && !is_valid_action) {
    annotate(fmt::format("`{}` is not a valid action.",
			 std::string_view{s, l}));
    return false;
  }

  // NotPrincipal must be used with "Effect":"Deny". Using it with "Effect":"Allow" is not supported.
  // cf. https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_elements_notprincipal.html
  // 每个字符串处理后都复查组合，因此先写效果或先写排除主体都能发现冲突。
  if (t && t->effect == Effect::Allow && !t->noprinc.empty()) {
    annotate("Allow with NotPrincipal is not allowed.");
    return false;
  }

  return true;
}

// 仅把数字原文追加到条件候选中，不在解析时预定比较类型。
bool ParseState::number(const char* s, size_t l) {
  // Top level!
  if (w->kind == TokenKind::cond_key) {
    // 最近一条语句的最后一个条件对应当前动态键。
    auto& t = pp->policy.statements.back();
    t.conditions.back().vals.emplace_back(s, l);
  } else {
    // Failure
    // 策略标识和动作等其他字段不接受裸数字。
    annotate("Numbers are not allowed outside condition arguments.");
    return false;
  }

  // 数字数组必须等结束事件才能把控制权交回操作符层。
  if (!arraying) {
    pp->s.pop_back();
  }

  return true;
}

// 复用数组层前只重置本条语句的去重状态。
void ParseState::reset() {
  pp->reset(pp->v);
}

// 打开对象时检查字段形态，并为每个语句对象分配独立条目。
bool ParseState::obj_start() {
  // 关键字必须允许对象，且同一层不能重复打开。
  if (w->objectable && !objecting) {
    objecting = true;
    // 仅语句入口追加条目，主体和条件对象继续填充当前条目。
    if (w->id == TokenID::Statement) {
      pp->policy.statements.emplace_back();
    }

    return true;
  }

  // 对象层级不合法时保留出错的关键字名称。
  annotate(fmt::format("The {} keyword cannot introduce an object.",
		       w->name));

  return false;
}


// 收到结束事件后释放整个数组所占的字段层。
bool ParseState::array_end() {
  // 数组必须已打开，且最后一项的对象已经结束。
  if (arraying && !objecting) {
    pp->s.pop_back();
    return true;
  }

  // 没有可闭合的数组时拒绝继续消费后续事件。
  annotate("Attempt to close unopened array.");
  return false;
}

ostream& operator <<(ostream& m, const MaskedIP& ip) {
  // I have a theory about why std::bitset is the way it is.
  if (ip.v6) {
    for (int i = 7; i >= 0; --i) {
      uint16_t hextet = 0;
      for (int j = 15; j >= 0; --j) {
	hextet |= (ip.addr[(i * 16) + j] << j);
      }
      m << hex << (unsigned int) hextet;
      if (i != 0) {
	m << ":";
      }
    }
  } else {
    // It involves Satan.
    for (int i = 3; i >= 0; --i) {
      uint8_t b = 0;
      for (int j = 7; j >= 0; --j) {
	b |= (ip.addr[(i * 8) + j] << j);
      }
      m << (unsigned int) b;
      if (i != 0) {
	m << ".";
      }
    }
  }
  m << "/" << dec << ip.prefix;
  // It would explain a lot
  return m;
}

// Case-sensitive matching of the ARN. Each of the six colon-delimited
// components of the ARN is checked separately and each can include multi-
// character match wildcards (*) or single-character match wildcards (?).
// 条件中的 ARN 先校验请求值的分段数量，再按策略模式匹配。
static bool arn_like(const std::string& input, const std::string& pattern)
{
  constexpr auto delim = [] (char c) { return c == ':'; };
  // 输入必须恰有五个冒号，即使模式有通配符也不能绕过此检查。
  if (std::count_if(input.begin(), input.end(), delim) != 5) {
    return false;
  }
  // 保持策略模式在前，按 ARN 专用规则逐段比较。
  return match_policy(pattern, input, MATCH_POLICY_ARN);
}

// 按请求环境解释条件，先处理键的存在性，再选择多值或类型化比较。
bool Condition::eval(const Environment& env, const LogOut& eval_log) const {
  // 变量展开结果仅属于本次检查，保留策略原文供其他请求复用。
  std::vector<std::string> runtime_vals;
  auto i = env.find(key);
  // 空值操作检查键是否缺失，优先于后缀及其他缺键规则。
  if (op == TokenID::Null) {
    // 键存在但内容为空也按存在处理，只有查无此键才产生真值。
    const std::string value = (i == env.end() ? "true" : "false");
    eval_log.format("Null check. key `{}` {}.", key,
                    i == env.end() ? "is not present"sv :
                                     "is present"sv);
    // 将存在性结果与策略提供的布尔候选逐一比较。
    return typed_any(std::equal_to<bool>{}, as_bool, value, vals, eval_log);
  }

  // 请求缺键时无需展开右侧变量，也不能解引用查找结果。
  if (i == env.end()) {
    // 这三类全称字符串条件在空集合上没有反例，直接成立。
    if (op == TokenID::ForAllValuesStringEquals ||
        op == TokenID::ForAllValuesStringEqualsIgnoreCase ||
        op == TokenID::ForAllValuesStringLike) {
      eval_log.format(
          "Evaluating `{}` when key `{}` is not present. Vacuously true.",
          condop_string(op), key);
      return true;
    } else {
      eval_log.format("Evaluating `{}` when key `{}` is not present. Returning {}.",
                      condop_string(op), key, ifexists ? "true" : "false");
      // 其他普通条件缺键时由后缀决定结果，否定操作也遵循此规则。
      return ifexists;
    }
  }

  // 仅标记过运行时引用的条件需要再查一次请求环境。
  if (isruntime) {
    // 取末项并剥去变量定界符，这里没有逐项替换混合数组中的变量。
    string k = vals.back();
    k.erase(0,2); //erase $, {
    k.erase(k.length() - 1, 1); //erase }
    // 被引用的键也可能是多值，缺失时展开结果保持为空。
    const auto& it = env.equal_range(k);
    for (auto itr = it.first; itr != it.second; itr++) {
      // 复制全部同名值作为字符串或 ARN 比较的候选。
      runtime_vals.emplace_back(itr->second);
    }
  }
  // 类型化分支仅取查找到的一个请求值，并使用原始候选列表。
  const auto& s = i->second;
  // 字符串和 ARN 分支则遍历该键的完整等值区间。
  const auto itr = env.equal_range(key);
  // Printable range because for fmt::format.
  const std::ranges::subrange prange(itr.first, itr.second);
  eval_log.format("Evaluating `{}` for `[{}]` against `[{}]`",
                  condop_string(op), fmt::join(prange, ","),
                  fmt::join(isruntime ? runtime_vals : vals, ","));
  switch (op) {
    // String!
  // 普通相等与存在量词共用任意一对相等即通过的规则。
  case TokenID::ForAnyValueStringEquals:
  case TokenID::StringEquals:
    return multimap_any(std::equal_to<std::string>(), itr,
                        isruntime ? runtime_vals : vals,
                        eval_log);

  // 任意一对相等都会使不等条件失败。
  case TokenID::StringNotEquals:
    return multimap_none(std::equal_to<std::string>(), itr,
                         isruntime ? runtime_vals : vals, eval_log);

  // 忽略大小写只改变值的比较，不改变环境键的查找。
  case TokenID::ForAnyValueStringEqualsIgnoreCase:
  case TokenID::StringEqualsIgnoreCase:
    return multimap_any(ci_equal_to(), itr, isruntime ? runtime_vals : vals,
                        eval_log);

  // 所有组合在忽略大小写后仍不相等才通过。
  case TokenID::StringNotEqualsIgnoreCase:
    return multimap_none(ci_equal_to(), itr, isruntime ? runtime_vals : vals,
                         eval_log);

  // 任意请求值命中一个通配模式即可。
  case TokenID::ForAnyValueStringLike:
  case TokenID::StringLike:
    return multimap_any(string_like(), itr, isruntime ? runtime_vals : vals,
                        eval_log);

  // 任一模式命中任一请求值都会排除本条件。
  case TokenID::StringNotLike:
    return multimap_none(string_like(), itr, isruntime ? runtime_vals : vals,
                         eval_log);

  // 每个请求值都要在候选中找到相等项。
  case TokenID::ForAllValuesStringEquals:
    return multimap_all(std::equal_to<std::string>(), itr,
                        isruntime ? runtime_vals : vals,
                        eval_log);

  // 每个请求值可由不同的模式覆盖。
  case TokenID::ForAllValuesStringLike:
    return multimap_all(string_like(), itr, isruntime ? runtime_vals : vals,
                        eval_log);

  // 全称比较保留逐值要求，只放宽大小写。
  case TokenID::ForAllValuesStringEqualsIgnoreCase:
    return multimap_all(ci_equal_to(), itr, isruntime ? runtime_vals : vals,
                        eval_log);

    // Numeric
  // 数值关系先将请求值和候选转换为双精度值。
  case TokenID::NumericEquals:
    return typed_any(std::equal_to<double>(), as_number, s, vals, eval_log);

  // 请求数值有效且没有等值候选时才成立。
  case TokenID::NumericNotEquals:
    return typed_none(std::equal_to<double>(), as_number, s, vals, eval_log);


  // 严格上界要求请求值小于至少一个有效候选。
  case TokenID::NumericLessThan:
    return typed_any(std::less<double>(), as_number, s, vals, eval_log);


  // 包含边界时，请求值等于上限也算匹配。
  case TokenID::NumericLessThanEquals:
    return typed_any(std::less_equal<double>(), as_number, s, vals, eval_log);

  // 严格下界仍以请求值为左操作数。
  case TokenID::NumericGreaterThan:
    return typed_any(std::greater<double>(), as_number, s, vals, eval_log);

  // 包含下界时允许与候选值相等。
  case TokenID::NumericGreaterThanEquals:
    return typed_any(std::greater_equal<double>(), as_number, s, vals,
                     eval_log);

    // Date!
  // 先统一到时间点再比较，文本格式不同也可能相等。
  case TokenID::DateEquals:
    return typed_any(std::equal_to<ceph::real_time>(), as_date, s, vals,
                     eval_log);

  // 有效请求时间不能等于任何有效候选时间。
  case TokenID::DateNotEquals:
    return typed_none(std::equal_to<ceph::real_time>(),
                      as_date, s, vals, eval_log);
  // 请求时间需早于至少一个候选时刻。
  case TokenID::DateLessThan:
    return typed_any(std::less<ceph::real_time>(), as_date, s, vals, eval_log);


  // 截止时刻本身也在允许的时间关系内。
  case TokenID::DateLessThanEquals:
    return typed_any(std::less_equal<ceph::real_time>(), as_date, s, vals,
                     eval_log);

  // 严格晚于候选时刻时才匹配。
  case TokenID::DateGreaterThan:
    return typed_any(std::greater<ceph::real_time>(), as_date, s, vals,
                     eval_log);

  // 起始时刻本身满足包含下界的时间比较。
  case TokenID::DateGreaterThanEquals:
    return typed_any(std::greater_equal<ceph::real_time>(), as_date, s,
		     vals, eval_log);

    // Bool!
  // 两侧都按布尔转换规则解释，再比较真假。
  case TokenID::Bool:
    return typed_any(std::equal_to<bool>(), as_bool, s, vals, eval_log);

    // Binary!
  // 先解码两侧的文本，再检查字节内容是否相同。
  case TokenID::BinaryEquals:
    return typed_any(std::equal_to<ceph::bufferlist>(), as_binary, s,
		     vals, eval_log);

    // IP Address!
  // 单个请求地址可通过与任一候选网络的前缀比较。
  case TokenID::IpAddress:
    return typed_any(std::equal_to<MaskedIP>(), as_network, s, vals, eval_log);

  // 请求地址必须可解析，且不能命中任何有效候选网段。
  case TokenID::NotIpAddress:
    return typed_none(std::equal_to<MaskedIP>(),
                      as_network, s, vals, eval_log);

    // Amazon Resource Names!
    // The ArnEquals and ArnLike condition operators behave identically.
  // 两种正向操作都允许模式匹配，并遍历同名请求值。
  case TokenID::ArnEquals:
  case TokenID::ArnLike:
    return multimap_any(arn_like, itr, isruntime ? runtime_vals : vals,
                        eval_log);
  // 两种反向操作均要求没有任何一对 ARN 匹配。
  case TokenID::ArnNotEquals:
  case TokenID::ArnNotLike:
    return multimap_none(arn_like, itr, isruntime ? runtime_vals : vals,
                         eval_log);

  default:
    eval_log.format("Unknown operation: Returning false.");
    // 未实现的操作符不能使条件成立。
    return false;
  }
}

// 将主机地址或带前缀的网络转换为统一位图及以位计的前缀长度。
boost::optional<MaskedIP> Condition::as_network(const string& s) {
  MaskedIP m;
  // 空输入没有可供地址解析的主机部分。
  if (s.empty()) {
    return boost::none;
  }

  // 先用冒号选择地址族，实际格式仍要由地址转换函数校验。
  m.v6 = (s.find(':') == string::npos) ? false : true;

  auto slash = s.find('/');
  // 未指定前缀时保留全部地址位，只代表单个主机。
  if (slash == string::npos) {
    m.prefix = m.v6 ? 128 : 32;
  } else {
    char* end = 0;
    // 从斜杠后一字节开始按十进制读取前缀。
    m.prefix = strtoul(s.data() + slash + 1, &end, 10);
    // 剩余字符或超过相应地址宽度的前缀都使转换失败。
    if (*end != 0 || (m.v6 && m.prefix > 128) ||
	(!m.v6 && m.prefix > 32)) {
      return boost::none;
    }
  }

  string t;
  auto p = &s;

  // 有前缀才复制地址部分，避免把斜杠传入地址转换接口。
  if (slash != string::npos) {
    t.assign(s, 0, slash);
    p = &t;
  }

  if (m.v6) {
    struct in6_addr a;
    // IPv6 文本必须能转换成完整的十六字节网络序地址。
    if (inet_pton(AF_INET6, p->c_str(), static_cast<void*>(&a)) != 1) {
      return boost::none;
    }

    // 从末字节开始逐个放到更高的八位区间，使右移能去掉主机位。
    m.addr |= Address(a.s6_addr[15]) << 0;
    m.addr |= Address(a.s6_addr[14]) << 8;
    m.addr |= Address(a.s6_addr[13]) << 16;
    m.addr |= Address(a.s6_addr[12]) << 24;
    m.addr |= Address(a.s6_addr[11]) << 32;
    m.addr |= Address(a.s6_addr[10]) << 40;
    m.addr |= Address(a.s6_addr[9]) << 48;
    m.addr |= Address(a.s6_addr[8]) << 56;
    m.addr |= Address(a.s6_addr[7]) << 64;
    m.addr |= Address(a.s6_addr[6]) << 72;
    m.addr |= Address(a.s6_addr[5]) << 80;
    m.addr |= Address(a.s6_addr[4]) << 88;
    m.addr |= Address(a.s6_addr[3]) << 96;
    m.addr |= Address(a.s6_addr[2]) << 104;
    m.addr |= Address(a.s6_addr[1]) << 112;
    m.addr |= Address(a.s6_addr[0]) << 120;
  } else {
    struct in_addr a;
    // IPv4 分支只接受对应地址族的有效文本。
    if (inet_pton(AF_INET, p->c_str(), static_cast<void*>(&a)) != 1) {
      return boost::none;
    }

    // 网络序整数转为主机序后写入位图低三十二位。
    m.addr = ntohl(a.s_addr);
  }

  // 保留原地址中的主机位，比较时再结合双方前缀决定移位量。
  return m;
}

template<typename Iterator>
ostream& print_array(ostream& m, Iterator begin, Iterator end) {
  if (begin == end) {
    m << "[]";
  } else {
    m << "[ ";
    std::copy(begin, end, std::experimental::make_ostream_joiner(m, ", "));
    m << " ]";
  }
  return m;
}

template<typename Iterator>
ostream& print_dict(ostream& m, Iterator begin, Iterator end) {
  m << "{ ";
  std::copy(begin, end, std::experimental::make_ostream_joiner(m, ", "));
  m << " }";
  return m;
}

ostream& operator <<(ostream& m, const Condition& c) {
  m << condop_string(c.op);
  if (c.ifexists) {
    m << "IfExists";
  }
  m << ": { " << c.key;
  print_array(m, c.vals.cbegin(), c.vals.cend());
  return m << " }";
}

// 逐层筛选语句的适用范围，只有全部检查通过才返回声明的效果。
Effect
Statement::eval(
    const Environment& e,
    boost::optional<const rgw::auth::Identity&> ida,
    uint64_t act,
    boost::optional<const ARN&> res,
    const LogOut& eval_log,
    boost::optional<rgw::auth::Principal>& principal) const {

  // 主体检查的拒绝仅表示当前语句不适用，不能据此否决其他语句。
  if (eval_principal(e, ida, eval_log, principal) == Effect::Deny) {
    eval_log.format("Passing.");
    return Effect::Pass;
  }

  // 请求带资源时，完全没有资源选择器的语句不参与判定。
  if (res && resource.empty() && notresource.empty()) {
    eval_log.format("A resource was specified but both Resource and NotResource "
                    "were empty. Passing.");
    return Effect::Pass;
  }
  // 角色信任策略求值可省略资源，此时带资源限制的语句也要跳过。
  if (!res && (!resource.empty() || !notresource.empty())) {
    eval_log.format("No resource was specified, but Resource or "
                    "NotResource was non-empty. Passing.");
    return Effect::Pass;
  }
  // 优先使用正向资源集合，只有它为空时才考虑排除集合。
  if (!resource.empty() && res) {
    eval_log.format("Checking Resource for {}:", res);
    // 遍历资源模式直到首次命中，全部落空才跳过语句。
    if (!std::any_of(
            resource.begin(), resource.end(),
            [&res, &eval_log](const ARN& pattern) {
              // 由策略中的 ARN 模式匹配请求的具体 ARN。
              if (pattern.match(*res)) {
                eval_log.format("Matched `{}`.", pattern);
                return true;
              }
              return false;
            })) {
      eval_log.format("No match in Resource. Passing.");
      return Effect::Pass;
    }
  } else if (!notresource.empty() && res) {
    eval_log.format("Checking NotResource for {}:", res);
    // 任意一个排除模式命中就足以让当前语句失效。
    if (std::any_of(
          notresource.begin(), notresource.end(),
          [&res, &eval_log](const ARN& pattern) {
            // 比较方向与正向资源相同，命中后的处理相反。
            if (pattern.match(*res)) {
              eval_log.format("Matched `{}`.", pattern);
              return true;
            }
            return false;
          })) {
      eval_log.format("Match found in NotResource. Passing.");
      return Effect::Pass;
    }
  }

  // 动作编号直接索引正向位图，仅填排除位图不会自动选中其他动作。
  if (!(action[act] == 1)) {
    eval_log.format("{} not found in Action. Passing.",
                    action_bit_string(action_t(act)));
    return Effect::Pass;
  }

  // 即使已命中正向动作，排除位仍能让该语句退出。
  if (notaction[act] == 1) {
    eval_log.format("{} found in NotAction. Passing.",
                    action_bit_string(action_t(act)));
    return Effect::Pass;
  }

  eval_log.format("Evaluating conditions:");
  // 条件按逻辑与合并，首个失败即停止，空条件列表直接通过。
  if (std::all_of(conditions.begin(), conditions.end(),
                  [&e, &eval_log](const Condition& c) {
                    // 每个条件都在同一份请求环境中查找自己的键。
                    return c.eval(e, eval_log);
                  })) {
    eval_log.format("Returning {}.", effect);
    // 到这里才区分语句声明的是允许还是显式拒绝。
    return effect;
  }

  eval_log.format("Passing.");
  // 条件不成立时忽略本条语句，继续考虑策略中的其他语句。
  return Effect::Pass;
}

// 单独判断身份是否适用，并在命中时向调用方提供匹配的策略主体。
Effect
Statement::eval_principal(
    const Environment& e,
    boost::optional<const rgw::auth::Identity&> ida,
    const LogOut& eval_log,
    boost::optional<rgw::auth::Principal>& principal) const {
  eval_log.format("Evaluating identity `{}`:", ida);
  // 身份和会话策略调用方可省略身份，此时跳过两组主体检查。
  if (ida) {
    auto is_identity = [&ida] (const auth::Principal& p) {
        // 将账户、角色及会话等主体的具体匹配交给已认证身份实现。
        return ida->is_identity(p);
      };

    // 先搜索排除集合，即使正向也能匹配仍以排除为先。
    auto p = std::find_if(noprinc.begin(), noprinc.end(), is_identity);
    if (p != noprinc.end()) { // NotPrincipal matched
      eval_log.format("Match in NotPrincipal, Denying.");
      // 返回主体检查失败，由调用入口决定是否转换为未命中。
      return Effect::Deny;
    }

    // 排除集合未命中仍需正向命中，空的正向集合也会失败。
    p = std::find_if(princ.begin(), princ.end(), is_identity);
    if (p == princ.end()) { // no Principal matched
      eval_log.format("No match in Principal, Denying.");
      return Effect::Deny;
    }

    // 返回集合遍历顺序中的首个匹配主体，供上层区分角色与角色会话。
    principal = *p; // return first match
  }
  // 缺省身份或成功匹配都只表示主体这一关通过。
  return Effect::Allow;
}

// 只合并条件结果，公共访问探测可在没有具体动作和资源时调用。
Effect Statement::eval_conditions(const Environment& e,
                                  const LogOut& eval_log) const {
  // 对所有条件做合取，没有条件的语句自动通过。
  if (std::all_of(
        conditions.begin(), conditions.end(),
        [&e, &eval_log](const Condition& c) {
          eval_log.format("Evaluating condition `{}`:", c);
          // 当前条件失败就停止检查此语句剩余条件。
          return c.eval(e, eval_log);
        })) {
      eval_log.format("Returning Allow.");
      return Effect::Allow;
    }

  eval_log.format("Returning Deny.");
  // 独立检查用拒绝表示条件失败，与完整语句求值的跳过不同。
  return Effect::Deny;
}

// 将动作位编号转成权限错误中可辨认的服务名和操作名。
std::string_view action_bit_string(action_t action) {
  switch (action) {
  case s3GetObject:
    return "s3:GetObject";

  case s3GetObjectVersion:
    return "s3:GetObjectVersion";

  case s3PutObject:
    return "s3:PutObject";

  case s3GetObjectAcl:
    return "s3:GetObjectAcl";

  case s3GetObjectVersionAcl:
    return "s3:GetObjectVersionAcl";

  case s3PutObjectAcl:
    return "s3:PutObjectAcl";

  case s3PutObjectVersionAcl:
    return "s3:PutObjectVersionAcl";

  case s3DeleteObject:
    return "s3:DeleteObject";

  case s3DeleteObjectVersion:
    return "s3:DeleteObjectVersion";

  case s3ListMultipartUploadParts:
    return "s3:ListMultipartUploadParts";

  case s3AbortMultipartUpload:
    return "s3:AbortMultipartUpload";

  case s3GetObjectTorrent:
    return "s3:GetObjectTorrent";

  case s3GetObjectVersionTorrent:
    return "s3:GetObjectVersionTorrent";

  case s3RestoreObject:
    return "s3:RestoreObject";

  case s3CreateBucket:
    return "s3:CreateBucket";

  case s3DeleteBucket:
    return "s3:DeleteBucket";

  case s3ListBucket:
    return "s3:ListBucket";

  case s3ListBucketVersions:
    return "s3:ListBucketVersions";

  case s3ListAllMyBuckets:
    return "s3:ListAllMyBuckets";

  case s3ListBucketMultipartUploads:
    return "s3:ListBucketMultipartUploads";

  case s3GetAccelerateConfiguration:
    return "s3:GetAccelerateConfiguration";

  case s3PutAccelerateConfiguration:
    return "s3:PutAccelerateConfiguration";

  case s3GetBucketAcl:
    return "s3:GetBucketAcl";

  case s3PutBucketAcl:
    return "s3:PutBucketAcl";

  case s3GetBucketOwnershipControls:
    return "s3:GetBucketOwnershipControls";

  case s3PutBucketOwnershipControls:
    return "s3:PutBucketOwnershipControls";

  case s3GetBucketCORS:
    return "s3:GetBucketCORS";

  case s3PutBucketCORS:
    return "s3:PutBucketCORS";

  case s3GetBucketEncryption:
    return "s3:GetBucketEncryption";

  case s3PutBucketEncryption:
    return "s3:PutBucketEncryption";

  case s3GetBucketVersioning:
    return "s3:GetBucketVersioning";

  case s3PutBucketVersioning:
    return "s3:PutBucketVersioning";

  case s3GetBucketRequestPayment:
    return "s3:GetBucketRequestPayment";

  case s3PutBucketRequestPayment:
    return "s3:PutBucketRequestPayment";

  case s3GetBucketLocation:
    return "s3:GetBucketLocation";

  case s3GetBucketPolicy:
    return "s3:GetBucketPolicy";

  case s3DeleteBucketPolicy:
    return "s3:DeleteBucketPolicy";

  case s3PutBucketPolicy:
    return "s3:PutBucketPolicy";

  case s3GetBucketNotification:
    return "s3:GetBucketNotification";

  case s3PutBucketNotification:
    return "s3:PutBucketNotification";

  case s3GetBucketLogging:
    return "s3:GetBucketLogging";

  case s3PutBucketLogging:
    return "s3:PutBucketLogging";

  case s3PostBucketLogging:
    return "s3:PostBucketLogging";

  case s3GetBucketTagging:
    return "s3:GetBucketTagging";

  case s3PutBucketTagging:
    return "s3:PutBucketTagging";

  case s3GetBucketWebsite:
    return "s3:GetBucketWebsite";

  case s3PutBucketWebsite:
    return "s3:PutBucketWebsite";

  case s3DeleteBucketWebsite:
    return "s3:DeleteBucketWebsite";

  case s3GetLifecycleConfiguration:
    return "s3:GetLifecycleConfiguration";

  case s3PutLifecycleConfiguration:
    return "s3:PutLifecycleConfiguration";

  case s3PutReplicationConfiguration:
    return "s3:PutReplicationConfiguration";

  case s3GetReplicationConfiguration:
    return "s3:GetReplicationConfiguration";

  case s3DeleteReplicationConfiguration:
    return "s3:DeleteReplicationConfiguration";

  case s3PutObjectTagging:
    return "s3:PutObjectTagging";

  case s3PutObjectVersionTagging:
    return "s3:PutObjectVersionTagging";

  case s3GetObjectTagging:
    return "s3:GetObjectTagging";

  case s3GetObjectVersionTagging:
    return "s3:GetObjectVersionTagging";

  case s3DeleteObjectTagging:
    return "s3:DeleteObjectTagging";

  case s3DeleteObjectVersionTagging:
    return "s3:DeleteObjectVersionTagging";

  case s3PutBucketObjectLockConfiguration:
    return "s3:PutBucketObjectLockConfiguration";

  case s3GetBucketObjectLockConfiguration:
    return "s3:GetBucketObjectLockConfiguration";

  case s3PutObjectRetention:
    return "s3:PutObjectRetention";

  case s3GetObjectRetention:
    return "s3:GetObjectRetention";

  case s3PutObjectLegalHold:
    return "s3:PutObjectLegalHold";

  case s3GetObjectLegalHold:
    return "s3:GetObjectLegalHold";

  case s3BypassGovernanceRetention:
    return "s3:BypassGovernanceRetention";

  case s3GetBucketPolicyStatus:
    return "s3:GetBucketPolicyStatus";

  case s3PutPublicAccessBlock:
    return "s3:PutPublicAccessBlock";

  case s3GetPublicAccessBlock:
    return "s3:GetPublicAccessBlock";

  case s3DeletePublicAccessBlock:
    return "s3:DeletePublicAccessBlock";

  case s3PutBucketPublicAccessBlock:
    return "s3:PutBucketPublicAccessBlock";

  case s3GetBucketPublicAccessBlock:
    return "s3:GetBucketPublicAccessBlock";

  case s3DeleteBucketPublicAccessBlock:
    return "s3:DeleteBucketPublicAccessBlock";

  case s3GetObjectAttributes:
    return "s3:GetObjectAttributes";

  case s3GetObjectVersionAttributes:
    return "s3:GetObjectVersionAttributes";

  case s3DescribeJob:
    return "s3:DescribeJob";

  case s3ReplicateDelete:
    return "s3:ReplicateDelete";

  case s3ReplicateObject:
    return "s3:ReplicateObject";

  case s3ReplicateTags:
    return "s3:ReplicateTags";

  case s3GetObjectVersionForReplication:
    return "s3:GetObjectVersionForReplication";

  case s3PutAccountPublicAccessBlock:
    return "s3:PutAccountPublicAccessBlock";

  case s3GetAccountPublicAccessBlock:
    return "s3:GetAccountPublicAccessBlock";

  case s3objectlambdaGetObject:
    return "s3-object-lambda:GetObject";

  case s3objectlambdaListBucket:
    return "s3-object-lambda:ListBucket";

  case iamPutUserPolicy:
    return "iam:PutUserPolicy";

  case iamGetUserPolicy:
    return "iam:GetUserPolicy";

  case iamListUserPolicies:
    return "iam:ListUserPolicies";

  case iamDeleteUserPolicy:
    return "iam:DeleteUserPolicy";

  case iamAttachUserPolicy:
    return "iam:AttachUserPolicy";

  case iamDetachUserPolicy:
    return "iam:DetachUserPolicy";

  case iamListAttachedUserPolicies:
    return "iam:ListAttachedUserPolicies";

  case iamCreateRole:
    return "iam:CreateRole";

  case iamDeleteRole:
    return "iam:DeleteRole";

  case iamGetRole:
    return "iam:GetRole";

  case iamModifyRoleTrustPolicy:
    return "iam:ModifyRoleTrustPolicy";

  case iamListRoles:
    return "iam:ListRoles";

  case iamPutRolePolicy:
    return "iam:PutRolePolicy";

  case iamGetRolePolicy:
    return "iam:GetRolePolicy";

  case iamListRolePolicies:
    return "iam:ListRolePolicies";

  case iamDeleteRolePolicy:
    return "iam:DeleteRolePolicy";

  case iamAttachRolePolicy:
    return "iam:AttachRolePolicy";

  case iamDetachRolePolicy:
    return "iam:DetachRolePolicy";

  case iamListAttachedRolePolicies:
    return "iam:ListAttachedRolePolicies";

  case iamCreateOIDCProvider:
    return "iam:CreateOIDCProvider";

  case iamDeleteOIDCProvider:
    return "iam:DeleteOIDCProvider";

  case iamGetOIDCProvider:
    return "iam:GetOIDCProvider";

  case iamListOIDCProviders:
    return "iam:ListOIDCProviders";

  case iamAddClientIdToOIDCProvider:
    return "iam:AddClientIdToOIDCProvider";

  case iamRemoveClientIdFromOIDCProvider:
    return "iam:RemoveClientIdFromOIDCProvider";

  case iamUpdateOIDCProviderThumbprint:
    return "iam:UpdateOIDCProviderThumbprint";

  case iamTagRole:
    return "iam:TagRole";

  case iamListRoleTags:
    return "iam:ListRoleTags";

  case iamUntagRole:
    return "iam:UntagRole";

  case iamUpdateRole:
    return "iam:UpdateRole";

  case iamCreateUser:
    return "iam:CreateUser";

  case iamGetUser:
    return "iam:GetUser";

  case iamUpdateUser:
    return "iam:UpdateUser";

  case iamDeleteUser:
    return "iam:DeleteUser";

  case iamListUsers:
    return "iam:ListUsers";

  case iamCreateAccessKey:
    return "iam:CreateAccessKey";

  case iamUpdateAccessKey:
    return "iam:UpdateAccessKey";

  case iamDeleteAccessKey:
    return "iam:DeleteAccessKey";

  case iamListAccessKeys:
    return "iam:ListAccessKeys";

  case iamCreateGroup:
    return "iam:CreateGroup";

  case iamGetGroup:
    return "iam:GetGroup";

  case iamUpdateGroup:
    return "iam:UpdateGroup";

  case iamDeleteGroup:
    return "iam:DeleteGroup";

  case iamListGroups:
    return "iam:ListGroups";

  case iamAddUserToGroup:
    return "iam:AddUserToGroup";

  case iamRemoveUserFromGroup:
    return "iam:RemoveUserFromGroup";

  case iamListGroupsForUser:
    return "iam:ListGroupsForUser";

  case iamPutGroupPolicy:
    return "iam:PutGroupPolicy";

  case iamGetGroupPolicy:
    return "iam:GetGroupPolicy";

  case iamListGroupPolicies:
    return "iam:ListGroupPolicies";

  case iamDeleteGroupPolicy:
    return "iam:DeleteGroupPolicy";

  case iamAttachGroupPolicy:
    return "iam:AttachGroupPolicy";

  case iamDetachGroupPolicy:
    return "iam:DetachGroupPolicy";

  case iamListAttachedGroupPolicies:
    return "iam:ListAttachedGroupPolicies";

  case iamGenerateCredentialReport:
    return "iam:GenerateCredentialReport";

  case iamGenerateServiceLastAccessedDetails:
    return "iam:GenerateServiceLastAccessedDetails";

  case iamSimulateCustomPolicy:
    return "iam:SimulateCustomPolicy";

  case iamSimulatePrincipalPolicy:
    return "iam:SimulatePrincipalPolicy";

  case iamGetAccountSummary:
    return "iam:GetAccountSummary";

  case stsAssumeRole:
    return "sts:AssumeRole";

  case stsAssumeRoleWithWebIdentity:
    return "sts:AssumeRoleWithWebIdentity";

  case stsGetSessionToken:
    return "sts:GetSessionToken";

  case stsTagSession:
    return "sts:TagSession";

  case snsSetTopicAttributes:
    return "sns:SetTopicAttributes";

  case snsGetTopicAttributes:
    return "sns:GetTopicAttributes";

  case snsDeleteTopic:
    return "sns:DeleteTopic";

  case snsPublish:
    return "sns:Publish";

  case snsCreateTopic:
    return "sns:CreateTopic";

  case snsListTopics:
    return "sns:ListTopics";

  case organizationsDescribeAccount:
    return "organizations:DescribeAccount";

  case organizationsDescribeOrganization:
    return "organizations:DescribeOrganization";

  case organizationsDescribeOrganizationalUnit:
    return "organizations:DescribeOrganizationalUnit";

  case organizationsDescribePolicy:
    return "organizations:DescribePolicy";

  case organizationsListChildren:
    return "organizations:ListChildren";

  case organizationsListParents:
    return "organizations:ListParents";

  case organizationsListPoliciesForTarget:
    return "organizations:ListPoliciesForTarget";

  case organizationsListRoots:
    return "organizations:ListRoots";

  case organizationsListPolicies:
    return "organizations:ListPolicies";

  case organizationsListTargetsForPolicy:
    return "organizations:ListTargetsForPolicy";

  case s3vectorsCreateIndex:
    return "s3vectors:CreateIndex";

  case s3vectorsCreateVectorBucket:
    return "s3vectors:CreateVectorBucket";

  case s3vectorsDeleteIndex:
    return "s3vectors:DeleteIndex";

  case s3vectorsDeleteVectorBucket:
    return "s3vectors:DeleteVectorBucket";

  case s3vectorsDeleteVectorBucketPolicy:
    return "s3vectors:DeleteVectorBucketPolicy";

  case s3vectorsDeleteVectors:
    return "s3vectors:DeleteVectors";

  case s3vectorsGetIndex:
    return "s3vectors:GetIndex";
  case s3vectorsGetIndexStats:
    return "s3vectors:GetIndexStats";
  case s3vectorsGetVectorBucket:
    return "s3vectors:GetVectorBucket";

  case s3vectorsGetVectorBucketPolicy:
    return "s3vectors:GetVectorBucketPolicy";

  case s3vectorsGetVectors:
    return "s3vectors:GetVectors";

  case s3vectorsListIndexes:
    return "s3vectors:ListIndexes";

  case s3vectorsListVectorBuckets:
    return "s3vectors:ListVectorBuckets";

  case s3vectorsListVectors:
    return "s3vectors:ListVectors";

  case s3vectorsPutVectorBucketPolicy:
    return "s3vectors:PutVectorBucketPolicy";

  case s3vectorsPutVectors:
    return "s3vectors:PutVectors";

  case s3vectorsQueryVectors:
    return "s3vectors:QueryVectors";

  // 服务汇总位用服务通配形式表示，区别于单个具体动作。
  case s3All:
    return "s3:*";

  case s3objectlambdaAll:
    return "s3-object-lambda:*";

  case iamAll:
    return "iam:*";

  case stsAll:
    return "sts:*";

  case snsAll:
    return "sns:*";

  case organizationsAll:
    return "organizations:*";

  case s3vectorsAll:
    return "s3vectors:*";

  // 位图上界与未知编号分别返回不同标记，二者都不是有效动作。
  case allCount:
    return "{invalidSentinel}";
  }
  return "{invalidUnknown}";
}

namespace {
ostream& print_actions(ostream& m, const Action_t a) {
  bool begun = false;
  m << "[ ";
  for (std::underlying_type_t<action_t> i = 0; i < allCount; ++i) {
    if (a[i] == 1) {
      if (begun) {
        m << ", ";
      } else {
        begun = true;
      }
      m << action_bit_string(action_t(i));
    }
  }
  if (begun) {
    m << " ]";
  } else {
    m << "]";
  }
  return m;
}
}

ostream& operator <<(ostream& m, const Statement& s) {
  m << "{ ";
  if (s.sid) {
    m << "Sid: " << *s.sid << ", ";
  }
  if (!s.princ.empty()) {
    m << "Principal: ";
    print_dict(m, s.princ.cbegin(), s.princ.cend());
    m << ", ";
  }
  if (!s.noprinc.empty()) {
    m << "NotPrincipal: ";
    print_dict(m, s.noprinc.cbegin(), s.noprinc.cend());
    m << ", ";
  }

  m << "Effect: " <<
    (s.effect == Effect::Allow ?
     (const char*) "Allow" :
     (const char*) "Deny");

  if (s.action.any() || s.notaction.any() || !s.resource.empty() ||
      !s.notresource.empty() || !s.conditions.empty()) {
    m << ", ";
  }

  if (s.action.any()) {
    m << "Action: ";
    print_actions(m, s.action);

    if (s.notaction.any() || !s.resource.empty() ||
	!s.notresource.empty() || !s.conditions.empty()) {
      m << ", ";
    }
  }

  if (s.notaction.any()) {
    m << "NotAction: ";
    print_actions(m, s.notaction);

    if (!s.resource.empty() || !s.notresource.empty() ||
	!s.conditions.empty()) {
      m << ", ";
    }
  }

  if (!s.resource.empty()) {
    m << "Resource: ";
    print_array(m, s.resource.cbegin(), s.resource.cend());

    if (!s.notresource.empty() || !s.conditions.empty()) {
      m << ", ";
    }
  }

  if (!s.notresource.empty()) {
    m << "NotResource: ";
    print_array(m, s.notresource.cbegin(), s.notresource.cend());

    if (!s.conditions.empty()) {
      m << ", ";
    }
  }

  if (!s.conditions.empty()) {
    m << "Condition: ";
    print_dict(m, s.conditions.cbegin(), s.conditions.cend());
  }

  return m << " }";
}

// 接管策略原文并同步解析，构造成功后才能交给调用方求值或存储。
Policy::Policy(CephContext* cct, const string* tenant,
	       std::string _text,
	       bool reject_invalid_principals)
  : text(std::move(_text)) {
  // 输入流读取成员持有的原文，生命周期覆盖本次解析。
  StringStream ss(text.data());
  // 将租户限制和无效主体处理方式传给回调，结果直接写入当前对象。
  PolicyParser pp(cct, tenant, *this, reject_invalid_principals);
  // 允许注释并保留数字原文，使条件比较阶段能按操作符转换类型。
  auto pr = Reader{}.Parse<kParseNumbersAsStringsFlag |
			   kParseCommentsFlag>(ss, pp);
  // 语法错误和回调拒绝都会中止构造，不返回部分填充的策略。
  if (!pr) {
    // 设置桶策略的调用方捕获此异常并将详细原因写入请求错误。
    throw PolicyParseException(pr, pp.annotation);
  }
}

// 对同一请求逐条求值，允许结果暂存到末尾，显式拒绝立即生效。
Effect Policy::eval(const Environment& e,
                    boost::optional<const rgw::auth::Identity&> ida,
                    std::uint64_t action,
                    boost::optional<const ARN&> resource,
                    const LogOut& eval_log,
                    boost::optional<rgw::auth::Principal>& principal) const
{
  // 初始没有命中的允许语句，空策略也沿用这一状态。
  auto allowed = false;
  eval_log.format("Evaluating policy:\n```\n{}\n```\n"
                  "Environment: {}\n"
                  "Principal: {}\n"
                  "Action: {}\n"
                  "Resource: {}",
                  text, e, ida, action_bit_string(action_t(action)),
                  resource);

  // 命中允许后仍需检查后续语句是否显式拒绝。
  for (auto& s : statements) {
    eval_log.format("Evaluating statement `{}`:", s);
    // 每条语句单独暂存主体，避免仅通过身份检查就覆盖此前结果。
    boost::optional<rgw::auth::Principal> princ_tmp;
    // 用同一身份、动作、资源和环境检查该语句的全部约束。
    auto g = s.eval(e, ida, action, resource, eval_log, princ_tmp);
    // 拒绝优先于先前允许，调用方应先看返回值再使用输出主体。
    if (g == Effect::Deny) {
      eval_log.format("Denying.");
      return g;
    } else if (g == Effect::Allow) {
      // 记录命中，后续未命中的语句不会清除此状态。
      allowed = true;
      // only overwrite output principal for matching statements
      // 多条允许语句命中时，输出以最后一条的主体为准。
      principal = std::move(princ_tmp);
    }
  }
  eval_log.format("{}", allowed ? "Allowing." : "Passing.");
  // 没有适用语句时返回未命中，上层合并策略后仍可能转查 ACL。
  return allowed ? Effect::Allow : Effect::Pass;
}

// 单独汇总主体检查，要求每条语句均通过，忽略动作、资源和声明效果。
Effect
Policy::eval_principal(
    const Environment& e,
    boost::optional<const rgw::auth::Identity&> ida,
    const LogOut& eval_log,
    boost::optional<rgw::auth::Principal>& principal) const {
  auto allowed = false;
  // 在各语句间复用输出主体，是否通过以最终返回值为准。
  for (auto& s : statements) {
    eval_log.format("Evaluating identity `{}` in statement `{}`:", ida, s);
    // 此处直接采用主体结果，不经过完整语句的未命中转换。
    auto g = s.eval_principal(e, ida, eval_log, principal);
    // 任一语句主体不匹配就结束整次独立检查。
    if (g == Effect::Deny) {
      eval_log.format("Denying.");
      return g;
    } else if (g == Effect::Allow) {
      allowed = true;
    }
  }
  eval_log.format("{}", allowed ? "Allowing." : "Denying.");
  // 必须至少检查过一条通过的语句，空策略返回拒绝。
  return allowed ? Effect::Allow : Effect::Deny;
}

// 独立条件检查只看各语句中的条件是否全部成立。
Effect Policy::eval_conditions(const Environment& e,
                               const LogOut& eval_log) const {
  auto allowed = false;
  // 逐条检查条件集合，不按语句声明的效果筛选。
  for (auto& s : statements) {
    eval_log.format("Evaluating conditions in statement `{}`", s);
    auto g = s.eval_conditions(e, eval_log);
    // 只要一组条件失败，其他语句的成功也不能抵消。
    if (g == Effect::Deny) {
      eval_log.format("Denying.");
      return g;
    } else if (g == Effect::Allow) {
      allowed = true;
    }
  }
  eval_log.format("{}", allowed ? "Allowing." : "Denying.");
  // 空策略没有成功记录，与一条无条件语句的结果不同。
  return allowed ? Effect::Allow : Effect::Deny;
}

ostream& operator <<(ostream& m, const Policy& p) {
  m << "{ Version: "
    << (p.version == Version::v2008_10_17 ? "2008-10-17" : "2012-10-17");

  if (p.id || !p.statements.empty()) {
    m << ", ";
  }

  if (p.id) {
    m << "Id: " << *p.id;
    if (!p.statements.empty()) {
      m << ", ";
    }
  }

  if (!p.statements.empty()) {
    m << "Statements: ";
    print_array(m, p.statements.cbegin(), p.statements.cend());
    m << ", ";
  }
  return m << " }";
}

// 公开性探测使用固定的示例环境，不读取当前请求的真实来源或身份。
static const Environment iam_all_env = {
					{"aws:SourceIp","1.1.1.1"},
					{"aws:UserId","anonymous"},
					{"s3:x-amz-server-side-encryption-aws-kms-key-id","secret"}
};

// 判断单条语句是否满足公共访问检查所用的通配授权条件。
struct IsPublicStatement
{
  // 借用本次探测的输出对象，各条语句共享相同的记录方式。
  const LogOut& eval_log;

  // 谓词随遍历使用，引用只在调用方提供的对象有效期间使用。
  IsPublicStatement(const LogOut& eval_log) :
    eval_log(eval_log)
  {}

  // 检查允许效果、通配主体及示例环境下的条件，不匹配具体动作或资源。
  bool operator()(const Statement& s) const {
    // 拒绝语句不会被当作公开授权，也不会抵消其他语句的探测结果。
    if (s.effect == Effect::Allow) {
      // 只遍历正向主体，具体账户或角色本身不能触发通配判断。
      for (const auto& p : s.princ) {
        if (p.is_wildcard()) {
          eval_log.format("Evaluating conditions in statement `{}`:", s);
          // 同一语句的所有主体共用条件，发现通配项后只需求值一次。
          return s.eval_conditions(iam_all_env, eval_log) == Effect::Allow;
        }
      }
    }
    // 未找到允许通配主体的路径时，本条语句不触发公开标记。
    return false;
  }
};


// 桶策略写入和访问限制检查只需找到一条符合探测规则的语句。
bool is_public(const Policy& p, const LogOut& eval_log)
{
  // 首次命中就停止，结果用于公共访问限制，不能代替完整请求授权。
  return std::any_of(p.statements.begin(), p.statements.end(),
                     IsPublicStatement(eval_log));
}

boost::optional<Principal> parse_principal(std::string&& s, string* errmsg) {
  keyword_hash tokens;
  auto colon = s.find(':') ;
  if (colon == s.npos) {
    if (errmsg) {
      *errmsg = "Identities are of the form SCHEMA:STRING";
    }
    return boost::none;
  }
  const auto w = tokens.lookup(s.data(), colon);
  if (!w || w->kind != TokenKind::princ_type) {
    if (errmsg) {
      *errmsg = fmt::format("`{}` is not a valid identity schema",
                            std::string_view{s.data(), colon});
    }
    return boost::none;
  }
  s.erase(0, colon + 1);
  return parse_principal_(w, std::move(s), errmsg);
}

// This function is only use from the policy testing tool, so it makes
// no sense for it to handle wildcards.
boost::optional<action_t>
parse_action(std::string_view s)
{
  for (const auto& [key, n] : actpairs) {
    if (boost::iequals(key, s)) {
      return rgw::IAM::action_t(n);
    }
  }
  return boost::none;
}
} // namespace IAM
} // namespace rgw
