// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <errno.h>
#include <regex>

#include "common/errno.h"
#include "common/Formatter.h"
#include "common/ceph_json.h"

#include "include/types.h"
#include "rgw_string.h"

#include "rgw_common.h"
#include "rgw_iam_managed_policy.h"
#include "rgw_op.h"
#include "rgw_process_env.h"
#include "rgw_rest.h"
#include "rgw_rest_iam.h"
#include "rgw_rest_user_policy.h"
#include "rgw_sal.h"
#include "services/svc_zone.h"

#define dout_subsys ceph_subsys_rgw

// 将具体操作的 IAM 动作与管理能力掩码分别交给两条授权路径。
RGWRestUserPolicy::RGWRestUserPolicy(uint64_t action, uint32_t perm)
  : action(action), perm(perm)
{
}

// 执行阶段由 complete 调用这里，初始化失败则由请求框架提前回包。
void RGWRestUserPolicy::send_response()
{
  // 非零结果交给统一映射，若主站已填错误码则保留其协议错误。
  if (op_ret) {
    set_req_state_err(s, op_ret);
  }
  // 输出状态后由 end_header 按需构造错误正文，并刷新和重置格式化器。
  dump_errno(s);
  end_header(s);
}

// 各操作在检查自身参数后都要取得合法的目标用户名。
int RGWRestUserPolicy::get_params()
{
  user_name = s->info.args.get("UserName");
  // 用户名校验不允许美元符号，因此带租户分隔符的输入会在这里被拒绝。
  if (!validate_iam_user_name(user_name, s->err.message)) {
    return -EINVAL;
  }
  return 0;
}

// 在权限求值前解析参数并确定本次操作针对的资源。
int RGWRestUserPolicy::init_processing(optional_yield y)
{
  // 虚调用先收集各动作专有参数，转发移除参数后仍可使用成员值。
  int r = get_params();
  // 参数不合法时不发起用户查询。
  if (r < 0) {
    return r;
  }

  // 依据所有者标识的实际类型决定用户名的解释方式。
  if (const auto* id = std::get_if<rgw_account_id>(&s->owner.id); id) {
    account_id = *id;

    // look up account user by UserName
    // 用已认证身份的租户限定账户内的名字查询。
    const std::string& tenant = s->auth.identity->get_tenant();
    // 加载结果归操作对象持有，后续读写复用该用户版本。
    r = driver->load_account_user_by_name(this, y, account_id,
                                          tenant, user_name, &user);

    // 将账户索引未命中翻译成 IAM 实体不存在。
    if (r == -ENOENT) {
      s->err.message = "No such UserName in the account";
      return -ERR_NO_SUCH_ENTITY;
    }
    // 仅成功时才可读取目标用户的路径和显示名。
    if (r >= 0) {
      // user ARN includes account id, path, and display name
      const RGWUserInfo& info = user->get_info();
      const std::string resource = string_cat_reserve(info.path, info.display_name);
      // 将账户号及带路径的资源名交给 IAM 授权。
      user_arn = rgw::ARN{resource, "user", account_id, true};
    }
  } else {
    // interpret UserName as a uid with optional tenant
    // 这里复用通用用户标识解析器，经过前面的名称校验后通常只有短标识。
    const auto uid = rgw_user{user_name};
    // user ARN includes tenant and user id
    user_arn = rgw::ARN{uid.id, "user", uid.tenant};

    // 先取得用户句柄，再读取实际元数据和属性。
    user = driver->get_user(uid);
    r = user->load_user(this, y);
    // 租户下未找到该标识时附上对应的错误原因。
    if (r == -ENOENT) {
      s->err.message = "No such UserName in the tenant";
      return -ERR_NO_SUCH_ENTITY;
    }
  }

  // 保留查询期间其他存储错误供请求框架提前结束。
  return r;
}

// 管理能力检查只使用本动作需要的读位或写位。
int RGWRestUserPolicy::check_caps(const RGWUserCaps& caps)
{
  return caps.check_cap("user-policy", perm);
}

// 区分请求者的管理能力与目标用户资源上的 IAM 授权。
int RGWRestUserPolicy::verify_permission(optional_yield y)
{
  // 匿名请求在检查能力之前即被拒绝。
  if (s->auth.identity->is_anonymous()) {
    return -EACCES;
  }

  // admin caps are required for non-account users
  // 检查的是发起请求的用户，能力满足即可直接通过。
  if (check_caps(s->user->get_caps()) == 0) {
    return 0;
  }

  // 能力未命中时对目标 ARN 求值身份和会话策略，账户身份要求明确允许。
  if (! verify_user_permission(this, s, user_arn, action)) {
    return -EACCES;
  }
  return 0;
}


// 写入动作保留 POST 原文，以便跨站转发。
RGWPutUserPolicy::RGWPutUserPolicy(const ceph::bufferlist& post_body)
  : RGWRestUserPolicy(rgw::IAM::iamPutUserPolicy, RGW_CAP_WRITE),
    post_body(post_body)
{
}

// 将策略名称和文档保存到本次写入对象。
int RGWPutUserPolicy::get_params()
{
  policy_name = s->info.args.get("PolicyName");
  // 名称校验失败时保留校验器提供的详细原因。
  if (!validate_iam_policy_name(policy_name, s->err.message)) {
    return -EINVAL;
  }

  policy = s->info.args.get("PolicyDocument");
  // 此处只要求文档非空，语法留到授权后的执行阶段检查。
  if (policy.empty()) {
    s->err.message = "Missing required element PolicyDocument";
    return -EINVAL;
  }

  // 最后复用公共的目标用户校验。
  return RGWRestUserPolicy::get_params();
}

// 用原始表单向元数据主站提交内联策略写入。
int RGWPutUserPolicy::forward_to_master(optional_yield y, const rgw::SiteConfig& site)
{
  RGWXMLDecoder::XMLParser parser;
  // 无法准备主站响应解析器时尚未发送请求。
  if (!parser.init()) {
    ldpp_dout(this, 0) << "ERROR: failed to initialize xml parser" << dendl;
    return -EINVAL;
  }

  // 从参数表移除正文中已有的字段，避免转发时重复携带。
  s->info.args.remove("UserName");
  s->info.args.remove("PolicyName");
  s->info.args.remove("PolicyDocument");
  s->info.args.remove("Action");
  s->info.args.remove("Version");

  // 使用请求者信息转发，主站错误详情写入当前请求。
  int r = forward_iam_request_to_master(this, site, s->user->get_info(),
                                        post_body, parser, s->info, s->err, y);
  // 转发错误原样返回给执行阶段。
  if (r < 0) {
    ldpp_dout(this, 20) << "ERROR: forward_iam_request_to_master failed with error code: " << r << dendl;
    return r;
  }
  return 0;
}

// 先验证文档，再按站点角色转发并更新本地用户。
void RGWPutUserPolicy::execute(optional_yield y)
{
  // validate the policy document
  try {
    // non-account identity policy is restricted to the current tenant
    // 非账户策略使用请求者租户限制资源，账户策略传空指针。
    const std::string* policy_tenant = account_id.empty() ?
        &s->user->get_tenant() : nullptr;

    // 构造临时策略完成解析，是否拒绝非法主体由配置决定。
    const rgw::IAM::Policy p(
      s->cct, policy_tenant, policy,
      s->cct->_conf.get_val<bool>("rgw_policy_reject_invalid_principals"));
  // 解析异常转为文档格式错误，此时尚未写入任何站点。
  } catch (const rgw::IAM::PolicyParseException& e) {
    ldpp_dout(this, 5) << "failed to parse policy: " << e.what() << dendl;
    s->err.message = e.what();
    op_ret = -ERR_MALFORMED_DOC;
    return;
  }

  const rgw::SiteConfig& site = *s->penv.site;
  // 非元数据主站先调用转发助手，无多站点周期时助手直接成功。
  if (!site.is_meta_master()) {
    op_ret = forward_to_master(y, site);
    // 转发失败不再修改本地属性。
    if (op_ret) {
      return;
    }
  }

  // 写入返回 ECANCELED 时清除版本并重载用户，最多重试十轮，耗尽映射为并发修改。
  op_ret = retry_raced_user_write(this, y, user.get(),
      [this, y] {
        // 每次尝试重新取属性，避免沿用冲突前的策略表。
        rgw::sal::Attrs& attrs = user->get_attrs();
        std::map<std::string, std::string> policies;
        // 首次写入从空表开始，已有属性则必须完整解码。
        if (auto it = attrs.find(RGW_ATTR_USER_POLICY); it != attrs.end()) try {
          decode(policies, it->second);
        // 旧数据损坏时停止，避免用新策略覆盖无法恢复的条目。
        } catch (const buffer::error& err) {
          ldpp_dout(this, 0) << "ERROR: failed to decode user policies" << dendl;
          return -EIO;
        }

        // 同名覆盖不增加条数，先合并才能检查实际总数。
        policies[policy_name] = policy;

        constexpr unsigned int USER_POLICIES_MAX_NUM = 100;
        // 负配置回退到一百条，零仍作为有效上限。
        const unsigned int max_num = s->cct->_conf->rgw_user_policies_max_num < 0 ?
          USER_POLICIES_MAX_NUM : s->cct->_conf->rgw_user_policies_max_num;
        // 合并后超过上限就返回限额错误，尚未替换用户属性。
        if (policies.size() > max_num) {
          ldpp_dout(this, 4) << "IAM user policies has reached the num config: "
                             << max_num << ", cant add another" << dendl;
          s->err.message =
              "The number of IAM user policies should not exceed allowed limit "
              "of " +
              std::to_string(max_num) + " policies.";
          return -ERR_LIMIT_EXCEEDED;
        }

        bufferlist bl;
        // 编码完整策略表并移交给用户属性集合。
        encode(policies, bl);
        attrs[RGW_ATTR_USER_POLICY] = std::move(bl);

        // 允许更新已有用户，驱动返回的版本冲突交由外层重试。
        return user->store_user(s, y, false);
      });

  // 本地更新成功才构造带请求号的响应，转发成功后本地仍可能失败。
  if (op_ret == 0) {
    s->formatter->open_object_section_in_ns("PutUserPolicyResponse", RGW_REST_IAM_XMLNS);
    s->formatter->open_object_section("ResponseMetadata");
    s->formatter->dump_string("RequestId", s->trans_id);
    s->formatter->close_section();
    s->formatter->close_section();
  }
}


// 读取正文与枚举名称使用不同的 IAM 动作。
RGWGetUserPolicy::RGWGetUserPolicy()
  : RGWRestUserPolicy(rgw::IAM::iamGetUserPolicy, RGW_CAP_READ)
{
}

// 以合法策略名和用户名共同定位内联文档。
int RGWGetUserPolicy::get_params()
{
  policy_name = s->info.args.get("PolicyName");
  // 名称校验失败时不进入用户加载阶段。
  if (!validate_iam_policy_name(policy_name, s->err.message)) {
    return -EINVAL;
  }

  // 保存公共参数供结果回显。
  return RGWRestUserPolicy::get_params();
}

// 从初始化取得的用户快照读取策略正文。
void RGWGetUserPolicy::execute(optional_yield y)
{
  std::map<std::string, std::string> policies;
  // 未设置属性时保留空表，与指定名称未命中走同一路径。
  if (auto it = user->get_attrs().find(RGW_ATTR_USER_POLICY); it != user->get_attrs().end()) {
    try {
      decode(policies, it->second);
    // 解码错误属于存储数据异常，不能按策略不存在返回。
    } catch (buffer::error& err) {
      ldpp_dout(this, 0) << "ERROR: failed to decode user policies" << dendl;
      op_ret = -EIO;
      return;
    }
  }

  // 按完整名称查找，避免产生默认空文档。
  auto policy = policies.find(policy_name);
  // 未命中时返回 IAM 实体不存在并跳过成功正文。
  if (policy == policies.end()) {
    s->err.message = "No such PolicyName on the user";
    op_ret = -ERR_NO_SUCH_ENTITY;
    return;
  }

  // 将请求号与策略查询结果放进同一响应。
  s->formatter->open_object_section_in_ns("GetUserPolicyResponse", RGW_REST_IAM_XMLNS);
  s->formatter->open_object_section("ResponseMetadata");
  s->formatter->dump_string("RequestId", s->trans_id);
  s->formatter->close_section();
  s->formatter->open_object_section("GetUserPolicyResult");
  // 返回用户、策略名以及保存时的原文。
  encode_json("PolicyName", policy_name , s->formatter);
  encode_json("UserName", user_name, s->formatter);
  encode_json("PolicyDocument", policy->second, s->formatter);
  s->formatter->close_section();
  s->formatter->close_section();
}


// 枚举名称只要求列表动作对应的权限。
RGWListUserPolicies::RGWListUserPolicies()
  : RGWRestUserPolicy(rgw::IAM::iamListUserPolicies, RGW_CAP_READ)
{
}

// 解析内联策略分页参数，默认页长取自操作成员。
int RGWListUserPolicies::get_params()
{
  marker = s->info.args.get("Marker");

  // 未传 MaxItems 时沿用初值，显式传入时尝试解析整数。
  int r = s->info.args.get_int("MaxItems", &max_items, max_items);
  // 此处只检查解析结果和上限，输出循环另外要求剩余数为正。
  if (r < 0 || max_items > 1000) {
    s->err.message = "Invalid value for MaxItems";
    return -EINVAL;
  }

  // 分页参数通过后继续校验目标用户。
  return RGWRestUserPolicy::get_params();
}

// 在有序策略表上生成一页名称，不输出文档。
void RGWListUserPolicies::execute(optional_yield y)
{
  std::map<std::string, std::string> policies;
  // 没有策略属性时仍返回合法空列表。
  if (auto it = user->get_attrs().find(RGW_ATTR_USER_POLICY); it != user->get_attrs().end()) {
    try {
      decode(policies, it->second);
    // 解码失败则终止枚举，避免把损坏数据报告为空。
    } catch (buffer::error& err) {
      ldpp_dout(this, 0) << "ERROR: failed to decode user policies" << dendl;
      op_ret = -EIO;
      return;
    }
  }

  s->formatter->open_object_section_in_ns("ListUserPoliciesResponse", RGW_REST_IAM_XMLNS);
  s->formatter->open_object_section("ResponseMetadata");
  s->formatter->dump_string("RequestId", s->trans_id);
  s->formatter->close_section();
  s->formatter->open_object_section("ListUserPoliciesResult");
  s->formatter->open_array_section("PolicyNames");
  // 标记指向首个尚未输出的名称，恢复时包含等于标记的项。
  auto policy = policies.lower_bound(marker);
  // 每输出一个名称消耗一个名额，页满或到表尾即停。
  for (; policy != policies.end() && max_items > 0; ++policy, --max_items) {
    s->formatter->dump_string("member", policy->first);
  }
  s->formatter->close_section(); // PolicyNames
  // 以是否还有未读项判断截断，恰好填满末页也能正确结束。
  const bool is_truncated = (policy != policies.end());
  encode_json("IsTruncated", is_truncated, s->formatter);
  // 只有未到表尾才能解引用迭代器生成下页标记。
  if (is_truncated) {
    encode_json("Marker", policy->first, s->formatter);
  }
  s->formatter->close_section(); // ListUserPoliciesResult
  s->formatter->close_section(); // ListUserPoliciesResponse
}


// 删除动作保留提交给主站的表单并要求写能力。
RGWDeleteUserPolicy::RGWDeleteUserPolicy(const ceph::bufferlist& post_body)
  : RGWRestUserPolicy(rgw::IAM::iamDeleteUserPolicy, RGW_CAP_WRITE),
    post_body(post_body)
{
}

// 删除按策略名定位，无需再次提交策略文档。
int RGWDeleteUserPolicy::get_params()
{
  policy_name = s->info.args.get("PolicyName");
  // 拒绝不合法的名称并保留具体错误信息。
  if (!validate_iam_policy_name(policy_name, s->err.message)) {
    return -EINVAL;
  }

  // 确认删除目标所属的用户。
  return RGWRestUserPolicy::get_params();
}

// 将具名策略删除请求交给元数据主站。
int RGWDeleteUserPolicy::forward_to_master(optional_yield y, const rgw::SiteConfig& site)
{
  RGWXMLDecoder::XMLParser parser;
  // 解析器初始化失败时不发起删除。
  if (!parser.init()) {
    ldpp_dout(this, 0) << "ERROR: failed to initialize xml parser" << dendl;
    return -EINVAL;
  }

  // 清理已经包含在删除表单中的查询字段。
  s->info.args.remove("UserName");
  s->info.args.remove("PolicyName");
  s->info.args.remove("Action");
  s->info.args.remove("Version");

  // 以调用者身份发送原始删除表单并接收主站状态。
  int r = forward_iam_request_to_master(this, site, s->user->get_info(),
                                        post_body, parser, s->info, s->err, y);
  // 主站失败时阻止后续本地删除。
  if (r < 0) {
    ldpp_dout(this, 20) << "ERROR: forward_iam_request_to_master failed with error code: " << r << dendl;
    return r;
  }
  return 0;
}

// 主站决定策略是否存在，其他站点在转发后对齐本地结果。
void RGWDeleteUserPolicy::execute(optional_yield y)
{
  const rgw::SiteConfig& site = *s->penv.site;
  // 仅非主站需要先转发删除。
  if (!site.is_meta_master()) {
    op_ret = forward_to_master(y, site);
    // 失败时保留转发结果供统一回包。
    if (op_ret) {
      return;
    }
  }

  // 重试闭包只重做本地读改写，不重复转发。
  op_ret = retry_raced_user_write(this, y, user.get(),
      [this, y, &site] {
        rgw::sal::Attrs& attrs = user->get_attrs();
        std::map<std::string, std::string> policies;
        // 每轮从当前用户版本恢复策略表，缺少属性等价于空表。
        if (auto it = attrs.find(RGW_ATTR_USER_POLICY); it != attrs.end()) try {
          decode(policies, it->second);
        // 损坏的策略表不能安全删除其中一项。
        } catch (const buffer::error& err) {
          ldpp_dout(this, 0) << "ERROR: failed to decode user policies" << dendl;
          return -EIO;
        }

        // 在当前版本上重新确认目标仍存在。
        auto policy = policies.find(policy_name);
        if (policy == policies.end()) {
          // 非主站转发已成功时，本地缺项无需再写。
          if (!site.is_meta_master()) {
            return 0; // delete succeeded on the master
          }
          // 主站未找到名称时明确报告目标不存在。
          s->err.message = "No such PolicyName on the user";
          return -ERR_NO_SUCH_ENTITY;
        }
        // 仅移除命中的内联策略。
        policies.erase(policy);

        bufferlist bl;
        // 即使删除最后一项也写回编码后的空表。
        encode(policies, bl);
        attrs[RGW_ATTR_USER_POLICY] = std::move(bl);

        // 将存储结果交回版本冲突处理逻辑。
        return user->store_user(s, y, false);
      });

  // 失败时不生成删除成功的响应元数据。
  if (op_ret < 0) {
    return;
  }

  // 成功正文只携带请求标识。
  s->formatter->open_object_section_in_ns("DeleteUserPoliciesResponse", RGW_REST_IAM_XMLNS);
  s->formatter->open_object_section("ResponseMetadata");
  s->formatter->dump_string("RequestId", s->trans_id);
  s->formatter->close_section();
  s->formatter->close_section();
}


// 绑定操作直接继承通用用户策略基类，不经过下方的账户专用初始化。
class RGWAttachUserPolicy_IAM : public RGWRestUserPolicy {
  // 保留跨站绑定请求的原始正文。
  bufferlist post_body;
  // 用户属性中保存的托管策略引用。
  std::string policy_arn;

  // 校验策略引用与目标用户名。
  int get_params() override;
  // 转发绑定动作并接收主站错误。
  int forward_to_master(optional_yield y, const rgw::SiteConfig& site);
 public:
  // 以独立的绑定动作检查用户策略写权限。
  explicit RGWAttachUserPolicy_IAM(const ceph::bufferlist& post_body)
    : RGWRestUserPolicy(rgw::IAM::iamAttachUserPolicy, RGW_CAP_WRITE),
      post_body(post_body) {}

  // 验证引用可解析后合并绑定集合。
  void execute(optional_yield y) override;
  // 标识托管策略绑定操作。
  const char* name() const override { return "attach_user_policy"; }
  // 供请求状态区分绑定与内联写入。
  RGWOpType get_type() override { return RGW_OP_ATTACH_USER_POLICY; }
};

// 先检查引用是否存在且长度合规，策略是否已知留到执行阶段判断。
int RGWAttachUserPolicy_IAM::get_params()
{
  policy_arn = s->info.args.get("PolicyArn");
  // 引用缺失或长度越界时返回参数错误。
  if (!validate_iam_policy_arn(policy_arn, s->err.message)) {
    return -EINVAL;
  }

  // 继续解析绑定目标的用户名。
  return RGWRestUserPolicy::get_params();
}

// 复用原始表单将绑定动作发往主站。
int RGWAttachUserPolicy_IAM::forward_to_master(optional_yield y, const rgw::SiteConfig& site)
{
  RGWXMLDecoder::XMLParser parser;
  // 响应解析器不可用时提前终止转发。
  if (!parser.init()) {
    ldpp_dout(this, 0) << "ERROR: failed to initialize xml parser" << dendl;
    return -EINVAL;
  }

  // 保留正文中的绑定参数，移除参数表中的副本。
  s->info.args.remove("UserName");
  s->info.args.remove("PolicyArn");
  s->info.args.remove("Action");
  s->info.args.remove("Version");

  // 用发起者信息转发，目标用户由表单指定。
  int r = forward_iam_request_to_master(this, site, s->user->get_info(),
                                        post_body, parser, s->info, s->err, y);
  // 将转发失败传回绑定操作。
  if (r < 0) {
    ldpp_dout(this, 20) << "ERROR: forward_iam_request_to_master failed with error code: " << r << dendl;
    return r;
  }
  return 0;
}

// 在保存引用前确认网关能够解析该托管策略。
void RGWAttachUserPolicy_IAM::execute(optional_yield y)
{
  // validate the policy arn
  try {
    // 用完整 ARN 查询托管策略定义。
    const auto p = rgw::IAM::get_managed_policy(s->cct, policy_arn);
    // 未识别的引用设置非零实体错误并停止绑定。
    if (!p) {
      op_ret = ERR_NO_SUCH_ENTITY;
      s->err.message = "The requested PolicyArn is not recognized";
      return;
    }
  // 已有定义解析失败则按策略文档错误回包。
  } catch (const rgw::IAM::PolicyParseException& e) {
    ldpp_dout(this, 5) << "failed to parse policy: " << e.what() << dendl;
    s->err.message = e.what();
    op_ret = -ERR_MALFORMED_DOC;
    return;
  }

  const rgw::SiteConfig& site = *s->penv.site;
  // 非主站在本地合并之前先提交绑定。
  if (!site.is_meta_master()) {
    op_ret = forward_to_master(y, site);
    // 转发未通过时不修改本地集合。
    if (op_ret) {
      return;
    }
  }

  // 冲突后重读用户并在最新集合中补入引用。
  op_ret = retry_raced_user_write(this, y, user.get(),
      [this, y] {
        rgw::sal::Attrs& attrs = user->get_attrs();
        rgw::IAM::ManagedPolicies policies;
        // 托管策略使用独立属性，缺失时从空集合开始。
        if (auto it = attrs.find(RGW_ATTR_MANAGED_POLICY); it != attrs.end()) try {
          decode(policies, it->second);
        // 解码失败时保留已有绑定数据并返回存储错误。
        } catch (buffer::error& err) {
          ldpp_dout(this, 0) << "ERROR: failed to decode user policies" << dendl;
          return -EIO;
        }
        // 集合按 ARN 去重，重复绑定仍会执行存储。
        policies.arns.insert(policy_arn);

        bufferlist bl;
        // 只编码引用集合，策略文档由托管策略定义提供。
        encode(policies, bl);
        attrs[RGW_ATTR_MANAGED_POLICY] = std::move(bl);

        // 返回本地写入结果以便识别版本冲突。
        return user->store_user(this, y, false);
      });

  // 成功写回后才填充绑定响应。
  if (op_ret == 0) {
    s->formatter->open_object_section_in_ns("AttachUserPolicyResponse", RGW_REST_IAM_XMLNS);
    s->formatter->open_object_section("ResponseMetadata");
    s->formatter->dump_string("RequestId", s->trans_id);
    s->formatter->close_section();
    s->formatter->close_section();
  }
}


// 解除绑定和列举绑定共用账户身份限制。
class RGWRestAttachedUserPolicy : public RGWRestUserPolicy {
 public:
  // 沿用基类构造时指定的动作和权限位。
  using RGWRestUserPolicy::RGWRestUserPolicy;
  // 在加载目标用户前检查账户上下文。
  int init_processing(optional_yield y) override;
};

// 先限制发起者身份，再进入通用用户解析流程。
int RGWRestAttachedUserPolicy::init_processing(optional_yield y)
{
  // managed policy is only supported for account users. adding them to
  // non-account roles would give blanket permissions to all buckets
  // 没有关联账户时以操作不允许结束。
  if (!s->auth.identity->get_account()) {
    s->err.message = "Managed policies are only supported for account users";
    return -ERR_METHOD_NOT_ALLOWED;
  }

  // 通过账户检查后仍需解析参数并装载授权资源。
  return RGWRestUserPolicy::init_processing(y);
}

// 从账户用户的托管策略集合解除一个 ARN 的关联。
class RGWDetachUserPolicy_IAM : public RGWRestAttachedUserPolicy {
  // 主站处理解绑时需要原表单。
  bufferlist post_body;
  // 用于精确匹配待移除绑定的完整引用。
  std::string policy_arn;

  // 解析解绑所需的用户及引用。
  int get_params() override;
  // 让主站先处理解除关联。
  int forward_to_master(optional_yield y, const rgw::SiteConfig& site);
 public:
  // 为解绑动作选择写能力。
  explicit RGWDetachUserPolicy_IAM(const bufferlist& post_body)
    : RGWRestAttachedUserPolicy(rgw::IAM::iamDetachUserPolicy, RGW_CAP_WRITE),
      post_body(post_body) {}

  // 在用户版本冲突时重新查找待删引用。
  void execute(optional_yield y) override;
  // 提供解绑动作的文本标识。
  const char* name() const override { return "detach_user_policy"; }
  // 记录解除托管策略绑定的类型。
  RGWOpType get_type() override { return RGW_OP_DETACH_USER_POLICY; }
};

// 解绑只检查引用是否存在且长度合规，不重新解析策略文档。
int RGWDetachUserPolicy_IAM::get_params()
{
  policy_arn = s->info.args.get("PolicyArn");
  // 引用未通过长度检查时不再解析目标用户。
  if (!validate_iam_policy_arn(policy_arn, s->err.message)) {
    return -EINVAL;
  }

  // 复用用户策略基类的用户名检查。
  return RGWRestAttachedUserPolicy::get_params();
}

// 在原始解绑请求上执行主站转发。
int RGWDetachUserPolicy_IAM::forward_to_master(optional_yield y, const rgw::SiteConfig& site)
{
  RGWXMLDecoder::XMLParser parser;
  // 解析器准备失败时直接返回参数错误。
  if (!parser.init()) {
    ldpp_dout(this, 0) << "ERROR: failed to initialize xml parser" << dendl;
    return -EINVAL;
  }

  // 去掉表单字段在参数表中的重复项。
  s->info.args.remove("UserName");
  s->info.args.remove("PolicyArn");
  s->info.args.remove("Action");
  s->info.args.remove("Version");

  // 由转发助手根据站点配置选择主站并解析返回状态。
  int r = forward_iam_request_to_master(this, site, s->user->get_info(),
                                        post_body, parser, s->info, s->err, y);
  // 保留错误码以阻止本地解绑。
  if (r < 0) {
    ldpp_dout(this, 20) << "ERROR: forward_iam_request_to_master failed with error code: " << r << dendl;
    return r;
  }
  return 0;
}

// 从用户属性中移除引用，不删除托管策略定义。
void RGWDetachUserPolicy_IAM::execute(optional_yield y)
{
  const rgw::SiteConfig& site = *s->penv.site;
  // 非主站先取得转发结果。
  if (!site.is_meta_master()) {
    op_ret = forward_to_master(y, site);
    // 失败时不尝试本地修改。
    if (op_ret) {
      return;
    }
  }

  // 每次重载后重新判断引用是否存在。
  op_ret = retry_raced_user_write(this, y, user.get(),
      [this, y, &site] {
        rgw::sal::Attrs& attrs = user->get_attrs();
        rgw::IAM::ManagedPolicies policies;
        // 未设置绑定属性则按空集合查找。
        if (auto it = attrs.find(RGW_ATTR_MANAGED_POLICY); it != attrs.end()) try {
          decode(policies, it->second);
        // 属性损坏时无法确定绑定关系，按存储错误退出。
        } catch (const buffer::error& err) {
          ldpp_dout(this, 0) << "ERROR: failed to decode user policies" << dendl;
          return -EIO;
        }

        // 只匹配完整 ARN 相同的条目。
        auto i = policies.arns.find(policy_arn);
        if (i == policies.arns.end()) {
          // 非主站已转发成功时，本地没有绑定也视为完成。
          if (!site.is_meta_master()) {
            return 0; // delete succeeded on the master
          }
          // 主站缺失绑定时返回非零实体错误。
          s->err.message = "No such PolicyArn on the user";
          return ERR_NO_SUCH_ENTITY;
        }
        // 删除命中的引用，保留同一用户的其他绑定。
        policies.arns.erase(i);

        bufferlist bl;
        // 将剩余集合重新编码到托管策略属性。
        encode(policies, bl);
        attrs[RGW_ATTR_MANAGED_POLICY] = std::move(bl);

        // 存储失败交回外层判断是否需要重试。
        return user->store_user(this, y, false);
      });

  // 仅零返回值生成解绑成功响应。
  if (op_ret == 0) {
    s->formatter->open_object_section_in_ns("DetachUserPolicyResponse", RGW_REST_IAM_XMLNS);
    s->formatter->open_object_section("ResponseMetadata");
    s->formatter->dump_string("RequestId", s->trans_id);
    s->formatter->close_section();
    s->formatter->close_section();
  }
}


// 按完整 ARN 分页列出账户用户绑定的托管策略。
class RGWListAttachedUserPolicies_IAM : public RGWRestAttachedUserPolicy {
  // 下页应包含的首个 ARN。
  std::string marker;
  // 默认每页一百条，输出时逐项扣减。
  int max_items = 100;
  // 校验页长并读取目标用户名。
  int get_params() override;
 public:
  // 列举绑定使用独立的只读动作。
  RGWListAttachedUserPolicies_IAM()
   : RGWRestAttachedUserPolicy(rgw::IAM::iamListAttachedUserPolicies, RGW_CAP_READ)
  {}
  // 从托管策略属性构造列表。
  void execute(optional_yield y) override;
  // 提供绑定列表的文本名称。
  const char* name() const override { return "list_attached_user_policies"; }
  // 将绑定列表与内联名称列表区分开。
  RGWOpType get_type() override { return RGW_OP_LIST_ATTACHED_USER_POLICIES; }
};

// 读取按 ARN 排序的分页起点和页长。
int RGWListAttachedUserPolicies_IAM::get_params()
{
  marker = s->info.args.get("Marker");

  // 缺少页长参数时保留默认值。
  int r = s->info.args.get_int("MaxItems", &max_items, max_items);
  // 解析失败或超过一千项时拒绝请求。
  if (r < 0 || max_items > 1000) {
    s->err.message = "Invalid value for MaxItems";
    return -EINVAL;
  }

  // 最后验证目标用户参数。
  return RGWRestAttachedUserPolicy::get_params();
}

// 不加载策略文档，直接从绑定集合生成名称和引用。
void RGWListAttachedUserPolicies_IAM::execute(optional_yield y)
{
  rgw::IAM::ManagedPolicies policies;
  const auto& attrs = user->get_attrs();
  // 未保存托管策略属性时返回空集合。
  if (auto it = attrs.find(RGW_ATTR_MANAGED_POLICY); it != attrs.end()) {
    try {
      decode(policies, it->second);
    // 解码异常时禁止输出不完整列表。
    } catch (buffer::error& err) {
      ldpp_dout(this, 0) << "ERROR: failed to decode user policies" << dendl;
      op_ret = -EIO;
      return;
    }
  }

  s->formatter->open_object_section_in_ns("ListAttachedUserPoliciesResponse", RGW_REST_IAM_XMLNS);
  s->formatter->open_object_section("ResponseMetadata");
  s->formatter->dump_string("RequestId", s->trans_id);
  s->formatter->close_section();
  s->formatter->open_object_section("ListAttachedUserPoliciesResult");
  s->formatter->open_array_section("AttachedPolicies");
  // 从不小于标记的首个 ARN 开始，允许上页标记对应项已被删除。
  auto policy = policies.arns.lower_bound(marker);
  // 每轮输出一个绑定并扣减剩余页长。
  for (; policy != policies.arns.end() && max_items > 0; ++policy, --max_items) {
    s->formatter->open_object_section("member");
    std::string_view arn = *policy;
    // 取第一个斜杠后的全部内容作为名称，找不到斜杠时省略名称。
    if (auto p = arn.find('/'); p != arn.npos) {
      s->formatter->dump_string("PolicyName", arn.substr(p + 1));
    }
    // 无论能否提取名称都输出原始 ARN。
    s->formatter->dump_string("PolicyArn", arn);
    s->formatter->close_section(); // member
  }
  s->formatter->close_section(); // AttachedPolicies
  // 存在未遍历的引用才标记为截断。
  const bool is_truncated = (policy != policies.arns.end());
  encode_json("IsTruncated", is_truncated, s->formatter);
  // 续页使用首个未返回的完整 ARN，不能改用显示名。
  if (is_truncated) {
    encode_json("Marker", *policy, s->formatter);
  }
  s->formatter->close_section(); // ListAttachedUserPoliciesResult
  s->formatter->close_section(); // ListAttachedUserPoliciesResponse
}


// IAM 动作表将绑定请求体交给新操作保存。
RGWOp* make_iam_attach_user_policy_op(const ceph::bufferlist& post_body) {
  return new RGWAttachUserPolicy_IAM(post_body);
}

// 解绑操作同样需要在请求处理期间持有正文。
RGWOp* make_iam_detach_user_policy_op(const ceph::bufferlist& post_body) {
  return new RGWDetachUserPolicy_IAM(post_body);
}

// 列表不转发，工厂忽略统一接口传来的正文。
RGWOp* make_iam_list_attached_user_policies_op(const ceph::bufferlist& unused) {
  return new RGWListAttachedUserPolicies_IAM();
}
