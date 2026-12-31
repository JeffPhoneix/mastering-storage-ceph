// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <regex>
#include <boost/tokenizer.hpp>

#include "rgw_auth_s3.h"
#include "rgw_rest_iam.h"

#include "rgw_rest_role.h"
#include "rgw_rest_user_policy.h"
#include "rgw_rest_oidc_provider.h"
#include "rgw_rest_iam_group.h"
#include "rgw_rest_iam_user.h"
#include "rgw_rest_conn.h"
#include "rgw_zone.h"
#include "rgw_rest_iam_account.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw

using namespace std;

// 统一操作工厂签名，允许需要跨区转发的操作保留原始表单。
using op_generator = RGWOp*(*)(const bufferlist&);
// 入口识别与实际分派共用同一张动作表，键按大小写精确匹配。
static const std::unordered_map<std::string_view, op_generator> op_generators = {
  // 创建和删除角色接收正文，读取角色则直接使用请求参数。
  {"CreateRole", [](const bufferlist& bl_post_body) -> RGWOp* {return new RGWCreateRole(bl_post_body);}},
  {"DeleteRole", [](const bufferlist& bl_post_body) -> RGWOp* {return new RGWDeleteRole(bl_post_body);}},
  {"GetRole", [](const bufferlist& bl_post_body) -> RGWOp* {return new RGWGetRole;}},
  // 更新信任策略与更新角色自身的权限策略走不同操作。
  {"UpdateAssumeRolePolicy", [](const bufferlist& bl_post_body) -> RGWOp* {return new RGWModifyRoleTrustPolicy(bl_post_body);}},
  {"ListRoles", [](const bufferlist& bl_post_body) -> RGWOp* {return new RGWListRoles;}},
  // 内联角色策略随角色保存，写操作接收完整请求体。
  {"PutRolePolicy", [](const bufferlist& bl_post_body) -> RGWOp* {return new RGWPutRolePolicy(bl_post_body);}},
  {"GetRolePolicy", [](const bufferlist& bl_post_body) -> RGWOp* {return new RGWGetRolePolicy;}},
  {"ListRolePolicies", [](const bufferlist& bl_post_body) -> RGWOp* {return new RGWListRolePolicies;}},
  {"DeleteRolePolicy", [](const bufferlist& bl_post_body) -> RGWOp* {return new RGWDeleteRolePolicy(bl_post_body);}},
  // 托管策略通过附加关系关联到角色，使用独立工厂。
  {"AttachRolePolicy", make_iam_attach_role_policy_op},
  {"DetachRolePolicy", make_iam_detach_role_policy_op},
  {"ListAttachedRolePolicies", make_iam_list_attached_role_policies_op},
  // 账户摘要从认证身份确定目标，不需要构造时传入正文。
  {"GetAccountSummary", [](const bufferlist& bl_post_body) -> RGWOp* {return new RGWGetAccountSummary;}},
  // 用户内联策略的读写与角色策略分别分派。
  {"PutUserPolicy", [](const bufferlist& bl_post_body) -> RGWOp* {return new RGWPutUserPolicy(bl_post_body);}},
  {"GetUserPolicy", [](const bufferlist& bl_post_body) -> RGWOp* {return new RGWGetUserPolicy;}},
  {"ListUserPolicies", [](const bufferlist& bl_post_body) -> RGWOp* {return new RGWListUserPolicies;}},
  {"DeleteUserPolicy", [](const bufferlist& bl_post_body) -> RGWOp* {return new RGWDeleteUserPolicy(bl_post_body);}},
  // 以下操作维护或列举用户与托管策略的关联。
  {"AttachUserPolicy", make_iam_attach_user_policy_op},
  {"DetachUserPolicy", make_iam_detach_user_policy_op},
  {"ListAttachedUserPolicies", make_iam_list_attached_user_policies_op},
    // 提供方的创建和变更保留原请求体，便于元数据主区执行。
    {"CreateOpenIDConnectProvider",
     [](const bufferlist& bl_post_body) -> RGWOp* {
       return new RGWCreateOIDCProvider(bl_post_body);
     }},
    // 列举提供方无需将表单传入操作构造函数。
    {"ListOpenIDConnectProviders",
     [](const bufferlist& bl_post_body) -> RGWOp* {
       return new RGWListOIDCProviders;
     }},
    // 单项查询从请求参数取得目标资源名。
    {"GetOpenIDConnectProvider", [](const bufferlist& bl_post_body) -> RGWOp* {
      return new RGWGetOIDCProvider;
    }},
    // 删除提供方与移除其单个客户端标识是不同动作。
    {"DeleteOpenIDConnectProvider",
     [](const bufferlist& bl_post_body) -> RGWOp* {
       return new RGWDeleteOIDCProvider(bl_post_body);
     }},
    // 增加可接受的客户端标识时传入原始表单。
    {"AddClientIDToOpenIDConnectProvider",
     [](const bufferlist& bl_post_body) -> RGWOp* {
       return new RGWAddClientIdToOIDCProvider(bl_post_body);
     }},
    // 移除客户端标识保留提供方记录。
    {"RemoveClientIDFromOpenIDConnectProvider",
     [](const bufferlist& bl_post_body) -> RGWOp* {
       return new RGWRemoveClientIdFromOIDCProvider(bl_post_body);
     }},
    // 证书指纹变更由专用操作读取请求列表。
    {"UpdateOpenIDConnectProviderThumbprint",
     [](const bufferlist& bl_post_body) -> RGWOp* {
       return new RGWUpdateOIDCProviderThumbprint(bl_post_body);
     }},
    // 角色标签写入和删除接收正文，列举标签只需请求上下文。
    {"TagRole",
     [](const bufferlist& bl_post_body) -> RGWOp* {
       return new RGWTagRole(bl_post_body);
     }},
    {"ListRoleTags", [](const bufferlist& bl_post_body) -> RGWOp* {return new RGWListRoleTags;}},
  {"UntagRole", [](const bufferlist& bl_post_body) -> RGWOp* {return new RGWUntagRole(bl_post_body);}},
  // 角色属性更新与上面的信任策略更新分别处理。
  {"UpdateRole", [](const bufferlist& bl_post_body) -> RGWOp* {return new RGWUpdateRole(bl_post_body);}},
  // 用户生命周期操作由用户模块工厂创建。
  {"CreateUser", make_iam_create_user_op},
  {"GetUser", make_iam_get_user_op},
  {"UpdateUser", make_iam_update_user_op},
  {"DeleteUser", make_iam_delete_user_op},
  {"ListUsers", make_iam_list_users_op},
  // 访问密钥有独立于用户属性的增改删查操作。
  {"CreateAccessKey", make_iam_create_access_key_op},
  {"UpdateAccessKey", make_iam_update_access_key_op},
  {"DeleteAccessKey", make_iam_delete_access_key_op},
  {"ListAccessKeys", make_iam_list_access_keys_op},
  // 组元数据与组成员关系使用不同的操作工厂。
  {"CreateGroup", make_iam_create_group_op},
  {"GetGroup", make_iam_get_group_op},
  {"UpdateGroup", make_iam_update_group_op},
  {"DeleteGroup", make_iam_delete_group_op},
  {"ListGroups", make_iam_list_groups_op},
  // 成员关系支持从组增删用户和按用户反查组。
  {"AddUserToGroup", make_iam_add_user_to_group_op},
  {"RemoveUserFromGroup", make_iam_remove_user_from_group_op},
  {"ListGroupsForUser", make_iam_list_groups_for_user_op},
  // 组内联策略与附加的托管策略分别列举。
  {"PutGroupPolicy", make_iam_put_group_policy_op},
  {"GetGroupPolicy", make_iam_get_group_policy_op},
  {"ListGroupPolicies", make_iam_list_group_policies_op},
  {"DeleteGroupPolicy", make_iam_delete_group_policy_op},
  // 附加或解绑托管策略只改变关联关系。
  {"AttachGroupPolicy", make_iam_attach_group_policy_op},
  {"DetachGroupPolicy", make_iam_detach_group_policy_op},
  {"ListAttachedGroupPolicies", make_iam_list_attached_group_policies_op},
};

// 共享入口已把表单参数写入请求状态，此处只探测动作归属。
bool RGWHandler_REST_IAM::action_exists(const req_state* s) 
{
  // 未带动作名时不接管该请求。
  if (s->info.args.exists("Action")) {
    const std::string action_name = s->info.args.get("Action");
    // 命中工厂表仅说明支持该动作，尚未执行认证。
    return op_generators.contains(action_name);
  }
  return false;
}

// 为 POST 实例化后续请求流程将认证和执行的操作。
RGWOp *RGWHandler_REST_IAM::op_post()
{
  // 独立检查动作参数，兼容未经过共享入口探测的调用。
  if (s->info.args.exists("Action")) {
    const std::string action_name = s->info.args.get("Action");
    // 以原始动作名查找工厂，不为未知动作选择默认实现。
    const auto action_it = op_generators.find(action_name);
    // 命中才把保存的表单交给工厂。
    if (action_it != op_generators.end()) {
      return action_it->second(bl_post_body);
    }
    ldpp_dout(s, 10) << "unknown action '" << action_name << "' for IAM handler" << dendl;
  } else {
    ldpp_dout(s, 10) << "missing action argument in IAM handler" << dendl;
  }
  // 缺少或无法识别动作时由框架处理未取得操作的情况。
  return nullptr;
}

// 在通用处理器初始化前标记当前请求使用 IAM 协议。
int RGWHandler_REST_IAM::init(rgw::sal::Driver* driver,
                              req_state *s,
                              rgw::io::BasicClient *cio)
{
  // 同时设置方言和协议位，后续错误处理可识别请求类型。
  s->dialect = "iam";
  s->prot_flags = RGW_REST_IAM;

  // 将驱动、请求状态与客户端连接绑定到处理器。
  return RGWHandler_REST::init(driver, s, cio);
}

// IAM 沿用 S3 的请求者认证流程。
int RGWHandler_REST_IAM::authorize(const DoutPrefixProvider* dpp, optional_yield y)
{
  // 传递同一请求状态和等待上下文，认证失败码交回请求框架。
  // S3 主策略负责应用认证身份，具体动作随后还要检查权限。
  return RGW_Auth_S3::authorize(dpp, driver, auth_registry, s, y);
}

// 为直接使用 IAM 管理器的调用者构造处理器。
RGWHandler_REST*
RGWRESTMgr_IAM::get_handler(rgw::sal::Driver* driver,
			    req_state* const s,
			    const rgw::auth::StrategyRegistry& auth_registry,
			    const std::string& frontend_prefix)
{
  // 此入口没有传入已读取的表单，初始正文为空。
  bufferlist bl;
  return new RGWHandler_REST_IAM(auth_registry, bl);
}

// 策略名称上限按字符串字节数计。
static constexpr size_t MAX_POLICY_NAME_LEN = 128;

// 校验策略名并在首个不满足的条件处给出原因。
bool validate_iam_policy_name(const std::string& name, std::string& err)
{
  // 空串按缺少必需参数处理。
  if (name.empty()) {
    err = "Missing required element PolicyName";
    return false;
  }

  // 超过一百二十八字节直接拒绝。
  if (name.size() > MAX_POLICY_NAME_LEN) {
    err = "PolicyName too long";
    return false;
  }

  // 策略名采用专门的字符集合，与用户名的规则不同。
  std::regex regex_policy_name("[A-Za-z0-9:=,.@-]+");
  // 必须整串匹配，出现集合外字符即失败。
  if (! std::regex_match(name, regex_policy_name)) {
    err = "PolicyName contains invalid characters";
    return false;
  }

  return true;
}

// 对策略资源名执行长度检查，不在此解析资源类型或查找策略。
bool validate_iam_policy_arn(const std::string& arn, std::string& err)
{
  // 将未提供资源名与长度不足区分开。
  if (arn.empty()) {
    err = "Missing required element PolicyArn";
    return false;
  }

  // 允许长度恰好为 2048 字节。
  if (arn.size() > 2048) {
    err = "PolicyArn must be at most 2048 characters long";
    return false;
  }

  // 非空但不足二十字节也不能通过。
  if (arn.size() < 20) {
    err = "PolicyArn must be at least 20 characters long";
    return false;
  }

  return true;
}

// 用户名最多占六十四字节。
static constexpr size_t MAX_USER_NAME_LEN = 64;

// 按必填、长度和字符集的顺序检查用户名。
bool validate_iam_user_name(const std::string& name, std::string& err)
{
  // 缺少用户名时返回对应字段的错误。
  if (name.empty()) {
    err = "Missing required element UserName";
    return false;
  }
  // 超出用户名上限时无需继续匹配。
  if (name.size() > MAX_USER_NAME_LEN) {
    err = "UserName too long";
    return false;
  }
  const std::regex pattern("[\\w+=,.@-]+");
  // 整个用户名只能由单词字符或列出的符号组成。
  if (!std::regex_match(name, pattern)) {
    err = "UserName contains invalid characters";
    return false;
  }
  return true;
}

// 按角色存储接口的长度约束校验角色名。
bool validate_iam_role_name(const std::string& name, std::string& err)
{
  // 空角色名不能用于定位角色。
  if (name.empty()) {
    err = "Missing required element RoleName";
    return false;
  }
  // 复用角色类的上限，避免另设一份长度常量。
  if (name.size() > rgw::sal::RGWRole::MAX_ROLE_NAME_LEN) {
    err = "RoleName too long";
    return false;
  }
  const std::regex pattern("[\\w+=,.@-]+");
  // 拒绝不在允许集合内的字符，包括路径分隔符。
  if (!std::regex_match(name, pattern)) {
    err = "RoleName contains invalid characters";
    return false;
  }
  return true;
}

// 组名按字节计量，上限高于用户名。
static constexpr size_t MAX_GROUP_NAME_LEN = 128;

// 核对组名并把失败原因写给调用方。
bool validate_iam_group_name(const std::string& name, std::string& err)
{
  // 空组名单独报告为缺少参数。
  if (name.empty()) {
    err = "Missing required element GroupName";
    return false;
  }
  // 长度超过一百二十八字节时拒绝。
  if (name.size() > MAX_GROUP_NAME_LEN) {
    err = "GroupName too long";
    return false;
  }
  const std::regex pattern("[\\w+=,.@-]+");
  // 组名必须整串满足与用户名相同的字符规则。
  if (!std::regex_match(name, pattern)) {
    err = "GroupName contains invalid characters";
    return false;
  }
  return true;
}

// 路径长度包括两端分隔符。
static constexpr size_t MAX_PATH_LEN = 512;

// 验证可直接拼入用户或组资源名的路径。
bool validate_iam_path(const std::string& path, std::string& err)
{
  // 先排除超过五百一十二字节的路径。
  if (path.size() > MAX_PATH_LEN) {
    err = "Path too long";
    return false;
  }
  // 允许单个根斜杠，其他路径两端必须为斜杠且中间至少有一个非空格可打印字符。
  const std::regex pattern("(/[!-~]+/)|(/)");
  // 空路径不匹配，调用方需要时应先补默认根路径。
  if (!std::regex_match(path, pattern)) {
    err = "Path contains invalid characters";
    return false;
  }
  return true;
}

// 将用户身份转换成用于 IAM 资源匹配的完整名称。
std::string iam_user_arn(const RGWUserInfo& info)
{
  // 根用户直接使用账户根资源，不拼接用户路径。
  if (info.type == TYPE_ROOT) {
    return fmt::format("arn:aws:iam::{}:root", info.account_id);
  }
  // 普通用户优先使用账户编号，未加入账户时用租户名占位。
  std::string_view acct = !info.account_id.empty()
      ? info.account_id : info.user_id.tenant;
  std::string_view path = info.path;
  // 空路径补成根目录，保证资源类型与名称之间有分隔符。
  if (path.empty()) {
    path = "/";
  }
  // 用户资源名末段采用显示名，不使用内部用户编号。
  return fmt::format("arn:aws:iam::{}:user{}{}",
                     acct, path, info.display_name);
}

// 按组所属账户构造组资源名。
std::string iam_group_arn(const RGWGroupInfo& info)
{
  std::string_view path = info.path;
  // 未显式指定组路径时以根路径连接组名。
  if (path.empty()) {
    path = "/";
  }
  // 组直接使用账户编号，没有用户资源的租户回退分支。
  return fmt::format("arn:aws:iam::{}:group{}{}",
                     info.account_id, path, info.name);
}

// try to parse the xml <ErrorResponse> response body
// 尝试将主区的结构化错误补入本次请求状态。
bool parse_aws_error_response(const std::string& input, rgw_err& err)
{
  RGWXMLParser parser;
  // 解析器不可用时让调用方继续依据 HTTP 状态处理。
  if (!parser.init()) {
    return false;
  }
  // 把整个正文作为最后一块 XML 输入，语法错误时停止提取。
  if (!parser.parse(input.c_str(), input.length(), 1)) {
    return false;
  }
  // 先定位错误响应外层，避免把成功正文当成错误。
  auto error_response = parser.find_first("ErrorResponse");
  if (!error_response) {
    return false;
  }
  // 只有内层错误对象存在才继续提取字段。
  auto error = error_response->find_first("Error");
  if (!error) {
    return false;
  }
  // 错误码和消息分别可选，缺失时保留原字段。
  if (auto code = error->find_first("Code"); code) {
    err.err_code = code->get_data();
  }
  // 将主区返回的说明交给本地错误响应使用。
  if (auto message = error->find_first("Message"); message) {
    err.message = message->get_data();
  }
  // 成功表示识别到错误对象，不要求两个子字段齐全。
  return true;
}

// 将 IAM 元数据请求交给主区，返回传输结果或可供操作读取的 XML。
int forward_iam_request_to_master(const DoutPrefixProvider* dpp,
                                  const rgw::SiteConfig& site,
                                  const RGWUserInfo& user,
                                  bufferlist& indata, RGWXMLParser& parser,
                                  const req_info& req, rgw_err& err,
                                  optional_yield y)
{
  // 从本次站点配置取得当前多站点拓扑。
  const auto& period = site.get_period();
  // 没有周期信息时直接本地执行，解析器没有远端结果。
  if (!period) {
    return 0; // not multisite
  }
  // 本区已是元数据主区时无需再次转发。
  if (site.is_meta_master()) {
    return 0; // don't need to forward metadata requests
  }
  const auto& pmap = period->period_map;
  // 先定位主区域组，再从该组定位主区。
  auto zg = pmap.zonegroups.find(pmap.master_zonegroup);
  // 拓扑引用的区域组不存在时无法建立转发连接。
  if (zg == pmap.zonegroups.end()) {
    return -EINVAL;
  }
  auto z = zg->second.zones.find(zg->second.master_zone);
  // 主区不在组内也按配置错误返回。
  if (z == zg->second.zones.end()) {
    return -EINVAL;
  }

  RGWAccessKey creds;
  // 有访问密钥时取映射首项，未按原请求的签名密钥编号筛选。
  if (auto i = user.access_keys.begin(); i != user.access_keys.end()) {
    creds.id = i->first;
    creds.key = i->second.key;
  }

  // use the master zone's endpoints
  // 用目标主区的端点与上述用户凭据建立转发连接。
  auto conn = RGWRESTConn{dpp->get_cct(), z->second.id, z->second.endpoints,
                          std::move(creds), zg->second.id, zg->second.api_name};
  bufferlist outdata;
  // 响应缓冲上限为 128 KiB。
  constexpr size_t max_response_size = 128 * 1024; // we expect a very small response
  // 传入请求信息、原始正文和可选等待上下文，等待主区返回。
  // 连接层仅对服务不可用错误重新选择端点，含首次在内最多尝试二十次。
  auto result = conn.forward_iam(dpp, req, max_response_size,
                                 &indata, &outdata, y);
  // 未取得 HTTP 状态时直接传播转发错误。
  if (!result) {
    return result.error();
  }
  // 先保存主区状态，后续即使无法解析错误正文也可据此映射。
  err.http_ret = *result;
  // 仅对带正文的错误响应尝试提取 AWS 错误字段。
  if (err.is_err() && outdata.length()) { // 4xx or 5xx
    std::ignore = parse_aws_error_response(rgw_bl_str(outdata), err);
  }
  // 按状态码转换为本地错误，错误正文的解析结果不替代状态判断。
  int ret = rgw_http_error_to_errno(err.http_ret);
  // HTTP 失败不再按成功结果解析。
  if (ret < 0) {
    return ret;
  }

  // 将响应转成可修改的文本以还原双引号实体。
  std::string r = rgw_bl_str(outdata);
  boost::replace_all(r, "&quot;", "\"");

  // 由调用者初始化的解析器接收完整正文，后续可按动作提取返回字段。
  if (!parser.parse(r.c_str(), r.length(), 1)) {
    ldpp_dout(dpp, 0) << "ERROR: failed to parse response from master zonegroup" << dendl;
    // 主区可能已完成写入，本地无法解读响应时返回输入输出错误。
    return -EIO;
  }
  return 0;
}
