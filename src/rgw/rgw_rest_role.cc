// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <algorithm>
#include <errno.h>
#include <iterator>
#include <regex>

#include "common/errno.h"
#include "common/Formatter.h"
#include "common/ceph_json.h"

#include "include/types.h"
#include "rgw_string.h"

#include "rgw_common.h"
#include "rgw_op.h"
#include "rgw_process_env.h"
#include "rgw_rest.h"
#include "rgw_rest_iam.h"
#include "rgw_rest_role.h"
#include "rgw_role.h"
#include "rgw_sal.h"

#define dout_subsys ceph_subsys_rgw

using namespace std;

// 角色操作先按目标 ARN 和具体 IAM 动作鉴权。
int RGWRestRole::verify_permission(optional_yield y)
{
  // 用户权限已经允许时无需额外授予管理能力。
  if (verify_user_permission(this, s, resource, action)) {
    return 0;
  }

  // 未获允许时由基类取当前用户的能力表，再回调下方检查。
  return RGWRESTOp::verify_permission(y);
}

// 将各操作构造时指定的读写位限定在 roles 能力项内。
int RGWRestRole::check_caps(const RGWUserCaps& caps)
{
  return caps.check_cap("roles", perm);
}

// 创建和单查共用角色字段，外层结果节点由各自的操作打开。
static void dump_iam_role(const RGWRoleInfo& role, Formatter *f)
{
  // 角色 ID 与可读名称分开返回，转发创建时还要从这里取回 ID。
  encode_json("RoleId", role.id, f);
  encode_json("RoleName", role.name, f);
  encode_json("Path", role.path, f);
  encode_json("Arn", role.arn, f);
  encode_json("CreateDate", role.creation_date, f);
  encode_json("Description", role.description, f);
  // 会话时长上限以秒表示，信任文档决定哪些主体可以扮演此角色。
  encode_json("MaxSessionDuration", role.max_session_duration, f);
  encode_json("AssumeRolePolicyDocument", role.trust_policy, f);
}

// 从同一批表单参数分别收集标签键和值，再按位置配对。
static int parse_tags(const DoutPrefixProvider* dpp,
                      const std::map<std::string, std::string>& params,
                      std::multimap<std::string, std::string>& tags,
                      std::string& message)
{
  vector<string> keys, vals;
  // 捕获成员编号，键和值各自维护插入位置。
  const regex pattern_key("Tags.member.([0-9]+).Key");
  const regex pattern_value("Tags.member.([0-9]+).Value");
  // 参数表按名称排序，遍历顺序未必等于编号的数值顺序。
  for (const auto& v : params) {
    string key_index="", value_index="";
    // 在当前参数名中查找键成员，实际标签名来自参数值。
    for(sregex_iterator it = sregex_iterator(
        v.first.begin(), v.first.end(), pattern_key);
        it != sregex_iterator(); it++) {
        smatch match;
        match = *it;
        key_index = match.str(1);
        ldpp_dout(dpp, 20) << "Key index: " << match.str(1) << dendl;
        // 只对捕获到编号的匹配项换算下标。
        if (!key_index.empty()) {
          int index = stoi(key_index);
          // 编号从一开始，插入要求偏移不超过当前长度，这里未检查跳号或零号。
          auto pos = keys.begin() + (index-1);
          keys.insert(pos, v.second);
        }
    }
    // 用独立的值序列接收同一编号对应的标签内容。
    for(sregex_iterator it = sregex_iterator(
        v.first.begin(), v.first.end(), pattern_value);
        it != sregex_iterator(); it++) {
        smatch match;
        match = *it;
        value_index = match.str(1);
        ldpp_dout(dpp, 20) << "Value index: " << match.str(1) << dendl;
        // 值的编号也必须能转换为整数并落在可插入范围内。
        if (!value_index.empty()) {
          int index = stoi(value_index);
          auto pos = vals.begin() + (index-1);
          vals.insert(pos, v.second);
        }
    }
  }
  // 数量不等就向调用者提供参数错误，此检查不能验证编号连续性。
  if (keys.size() != vals.size()) {
    message = "Tags array found mismatched Keys/Values";
    return -EINVAL;
  }
  // 相同位置组成一对，多重映射允许保留同名条目。
  for (size_t i = 0; i < keys.size(); i++) {
    tags.emplace(keys[i], vals[i]);
    ldpp_dout(dpp, 4) << "Tag Key: " << keys[i] << " Tag Value is: " << vals[i] << dendl;
  }
  return 0;
}

// 把路径和名称拼成角色资源部分，供 IAM 策略匹配。
static rgw::ARN make_role_arn(const std::string& path,
                              const std::string& name,
                              const std::string& account)
{
  return {string_cat_reserve(path, name), "role", account, true};
}

// 按名称读取已有角色，同时交回执行对象和鉴权所需的完整资源。
static int load_role(const DoutPrefixProvider* dpp, optional_yield y,
                     rgw::sal::Driver* driver, const rgw_account_id& account_id,
                     const std::string& tenant, const std::string& name,
                     std::unique_ptr<rgw::sal::RGWRole>& role,
                     rgw::ARN& resource, std::string& message)
{
  // 先用租户和可选账户选择查找范围，此时还不知道存储中的路径。
  role = driver->get_role(name, tenant, account_id);
  // 把请求的让出上下文传给存储读取，返回后再检查结果。
  const int r = role->load_by_name(dpp, y);
  // 将存储层的缺失转换为角色接口专用错误。
  if (r == -ENOENT) {
    message = "No such RoleName in the tenant";
    return -ERR_NO_ROLE_FOUND;
  }
  // 其他读错误原样上交，不能据此拼出可授权的资源。
  if (r >= 0) {
    // construct the ARN once we know the path
    // 账户角色使用账户编号，传统角色以租户填充 ARN 的账户段。
    const auto& arn_account = !account_id.empty() ? account_id : tenant;
    // 采用读回的路径和名称，避免按请求猜测已有角色的位置。
    resource = make_role_arn(role->get_path(),
                             role->get_name(),
                             arn_account);
  }
  return r;
}

// check the current role count against account limit
// 在创建前检查账户剩余额度，计数与后续创建之间没有预留名额。
int check_role_limit(const DoutPrefixProvider* dpp, optional_yield y,
                     rgw::sal::Driver* driver, std::string_view account_id,
                     std::string& err)
{
  RGWAccountInfo account;
  rgw::sal::Attrs attrs; // unused
  RGWObjVersionTracker objv; // unused
  // 读取该账户自己的角色数上限，属性和版本只作为接口输出。
  int r = driver->load_account_by_id(dpp, y, account_id, account, attrs, objv);
  // 账户读取失败时不能按无限额放行。
  if (r < 0) {
    ldpp_dout(dpp, 4) << "failed to load iam account "
        << account_id << ": " << cpp_strerror(r) << dendl;
    return r;
  }

  // 负值跳过计数，零值仍进入限额判断。
  if (account.max_roles < 0) { // max_roles < 0 means unlimited
    return 0;
  }

  uint32_t count = 0;
  // 只统计当前账户的角色，读取失败直接终止本次检查。
  r = driver->count_account_roles(dpp, y, account_id, count);
  if (r < 0) {
    ldpp_dout(dpp, 4) << "failed to count roles for iam account "
        << account_id << ": " << cpp_strerror(r) << dendl;
    return r;
  }
  // 当前数量等于上限时也没有新角色的空间。
  if (std::cmp_greater_equal(count, account.max_roles)) {
    err = fmt::format("Role limit {} exceeded", account.max_roles);
    return -ERR_LIMIT_EXCEEDED;
  }
  return 0;
}


// 在权限检查前校验创建参数并确定待创建角色的 ARN。
int RGWCreateRole::init_processing(optional_yield y)
{
  role_name = s->info.args.get("RoleName");
  // 非法名称的具体原因由校验器写入请求错误信息。
  if (!validate_iam_role_name(role_name, s->err.message)) {
    return -EINVAL;
  }

  role_path = s->info.args.get("Path");
  // 缺省路径使用根目录，让鉴权和创建使用同一条路径。
  if (role_path.empty()) {
    role_path = "/";
  // 显式路径必须满足 IAM 路径约束。
  } else if (!validate_iam_path(role_path, s->err.message)) {
    return -EINVAL;
  }

  // 单独保留信任文档、描述和以秒表示的会话上限，供构造角色使用。
  trust_policy = s->info.args.get("AssumeRolePolicyDocument");
  description = s->info.args.get("Description");
  max_session_duration = s->info.args.get("MaxSessionDuration");

  // 创建必须提供信任文档，缺失与文档格式错误分别回报。
  if (trust_policy.empty()) {
    s->err.message = "Missing required element AssumeRolePolicyDocument";
    return -EINVAL;
  }
  try {
    // 试构造 IAM 策略，不限定租户，按配置决定是否拒绝非法主体。
    const rgw::IAM::Policy p(
      s->cct, nullptr, trust_policy,
      s->cct->_conf.get_val<bool>("rgw_policy_reject_invalid_principals"));
  }
  // 将解析异常说明带回请求，并转换为策略文档错误。
  catch (rgw::IAM::PolicyParseException& e) {
    ldpp_dout(this, 5) << "failed to parse policy '" << trust_policy << "' with: " << e.what() << dendl;
    s->err.message = e.what();
    return -ERR_MALFORMED_DOC;
  }
  // 此处以字符串字节数约束描述长度。
  if (description.size() > 1000) {
    s->err.message = "Description exceeds maximum length of 1000 characters.";
    return -EINVAL;
  }

  // 先配齐标签再检查条数，解析失败保留原错误信息。
  int ret = parse_tags(this, s->info.args.get_params(), tags, s->err.message);
  if (ret < 0) {
    return ret;
  }

  // 创建时按键值对总数检查上限，重复键也计数。
  if (tags.size() > 50) {
    s->err.message = "Tags count cannot exceed 50";
    return -ERR_LIMIT_EXCEEDED;
  }


  // 从请求所有者的类型判断新角色是否归账户所有。
  if (const auto* id = std::get_if<rgw_account_id>(&s->owner.id); id) {
    account_id = *id;
    resource = make_role_arn(role_path, role_name, *id);

    // 只有账户分支读取角色配额，超限在执行写入前返回。
    ret = check_role_limit(this, y, driver, account_id, s->err.message);
    if (ret < 0) {
      return ret;
    }
  } else {
    // 无账户编号时使用当前用户的租户构建目标资源。
    resource = make_role_arn(role_path, role_name, s->user->get_tenant());
  }
  return 0;
}

// 先确定角色归属，必要时向元数据主区取得标识，再在本区创建。
void RGWCreateRole::execute(optional_yield y)
{
  std::string user_tenant = s->user->get_tenant();
  // 用已校验的参数构造存储层角色对象，实际写入在后面的 create。
  std::unique_ptr<rgw::sal::RGWRole> role = driver->get_role(role_name,
							    user_tenant,
							    account_id,
							    role_path,
							    trust_policy,
							    description,
							    max_session_duration,
	                tags);
  // 调用者带租户时，拒绝角色解析出的租户与之不符的请求。
  if (!user_tenant.empty() && role->get_tenant() != user_tenant) {
    ldpp_dout(this, 20) << "ERROR: the tenant provided in the role name does not match with the tenant of the user creating the role"
    << dendl;
    op_ret = -EINVAL;
    return;
  }

  // 主区本地创建时保留空标识，转发路径改用主区返回值。
  std::string role_id;

  const rgw::SiteConfig& site = *s->penv.site;
  // 非主区需要解析主区的创建结果以复用同一个角色身份。
  if (!site.is_meta_master()) {
    RGWXMLDecoder::XMLParser parser;
    // 无法解析回包时在发送请求前退出。
    if (!parser.init()) {
      ldpp_dout(this, 0) << "ERROR: failed to initialize xml parser" << dendl;
      op_ret = -EINVAL;
      return;
    }

    bufferlist data;
    // 从查询参数移除已随原始表单转发的字段，保留请求体本身。
    s->info.args.remove("RoleName");
    s->info.args.remove("Path");
    s->info.args.remove("AssumeRolePolicyDocument");
    s->info.args.remove("MaxSessionDuration");
    s->info.args.remove("Action");
    s->info.args.remove("Version");
    auto& val_map = s->info.args.get_params();
    // 扫描其余参数，筛出表单中的编号标签。
    for (auto it = val_map.begin(); it!= val_map.end(); it++) {
      if (it->first.find("Tags.member.") == 0) {
        // 删除当前元素会使当前迭代器失效，循环尾仍对它递增。
        val_map.erase(it);
      }
    }

    // 将原请求体和调用用户信息交给主区转发逻辑，错误详情沿请求状态返回。
    op_ret = forward_iam_request_to_master(this, site, s->user->get_info(),
                                           bl_post_body, parser, s->info, s->err, y);
    // 转发失败时不尝试本地创建。
    if (op_ret < 0) {
      ldpp_dout(this, 20) << "ERROR: forward_iam_request_to_master failed with error code: " << op_ret << dendl;
      return;
    }

    // 主区可能已经写入，后续解析失败只终止本地步骤。
    XMLObj* create_role_resp_obj = parser.find_first("CreateRoleResponse");;
    if (!create_role_resp_obj) {
      ldpp_dout(this, 5) << "ERROR: unexpected xml: CreateRoleResponse" << dendl;
      op_ret = -EINVAL;
      return;
    }

    // 必须在创建响应内找到结果节点，不能从任意位置取角色。
    XMLObj* create_role_res_obj = create_role_resp_obj->find_first("CreateRoleResult");
    if (!create_role_res_obj) {
      ldpp_dout(this, 5) << "ERROR: unexpected xml: CreateRoleResult" << dendl;
      op_ret = -EINVAL;
      return;
    }

    XMLObj* role_obj = nullptr;
    if (create_role_res_obj) {
      // 从结果中定位角色对象，缺少该层同样按无效回包处理。
      role_obj = create_role_res_obj->find_first("Role");
    }
    if (!role_obj) {
      ldpp_dout(this, 5) << "ERROR: unexpected xml: Role" << dendl;
      op_ret = -EINVAL;
      return;
    }

    try {
      if (role_obj) {
        // 强制解出角色 ID，创建时间则按可选字段回填。
        RGWXMLDecoder::decode_xml("RoleId", role_id, role_obj, true);
        RGWXMLDecoder::decode_xml("CreateDate", role->get_info().creation_date, role_obj);
      }
    // 解码异常转成参数错误，避免本地另行分配角色 ID。
    } catch (RGWXMLDecoder::err& err) {
      ldpp_dout(this, 5) << "ERROR: unexpected xml: RoleId" << dendl;
      op_ret = -EINVAL;
      return;
    }
    ldpp_dout(this, 0) << "role_id decoded from master zonegroup response is " << role_id << dendl;
  }

  // 角色层在标识为空时生成新 ID，再独占创建记录，重名结果按区域区分。
  op_ret = role->create(s, role_id, y);
  if (op_ret == -EEXIST) {
    // 主区直接创建遇到同名角色应向客户端报告冲突。
    if (site.is_meta_master()) {
      op_ret = -ERR_ROLE_EXISTS;
      return;
    }
    // the forwarded request succeeded on the metadata master. if we get
    // EEXIST now, it's probably because metadata sync raced to replicate
    // this first
    // 转发已成功时把本区重名视为同步抢先完成，不再重复创建。
    op_ret = 0;
  }

  // 其他存储错误保留在 op_ret 中，只有成功才编码角色和请求编号。
  if (op_ret == 0) {
    s->formatter->open_object_section("CreateRoleResponse");
    s->formatter->open_object_section("CreateRoleResult");
    s->formatter->open_object_section("Role");
    // 以本地角色对象中的最终字段填充创建结果。
    dump_iam_role(role->get_info(), s->formatter);
    s->formatter->close_section();
    s->formatter->close_section();
    s->formatter->open_object_section("ResponseMetadata");
    s->formatter->dump_string("RequestId", s->trans_id);
    s->formatter->close_section();
    s->formatter->close_section();
  }
}

// 删除前先解析目标角色，供鉴权和后续带版本删除共用。
int RGWDeleteRole::init_processing(optional_yield y)
{
  role_name = s->info.args.get("RoleName");
  // 拒绝不符合 IAM 命名要求的删除目标。
  if (!validate_iam_role_name(role_name, s->err.message)) {
    return -EINVAL;
  }

  // 有账户身份时将查找限制在该账户内。
  if (const auto& account = s->auth.identity->get_account(); account) {
    account_id = account->id;
  }
  // 按名称加载角色，缺失会在进入删除执行阶段之前返回。
  return load_role(this, y, driver, account_id, s->user->get_tenant(),
                   role_name, role, resource, s->err.message);
}

// 删除时由主区裁决策略依赖冲突，再处理本地同步竞态。
void RGWDeleteRole::execute(optional_yield y)
{
  const rgw::SiteConfig& site = *s->penv.site;
  // 非主区先准备接收删除请求的主区响应。
  if (!site.is_meta_master()) {
    RGWXMLDecoder::XMLParser parser;
    // 此处初始化失败只设置状态，后面的转发仍会覆盖该值。
    if (!parser.init()) {
      ldpp_dout(this, 0) << "ERROR: failed to initialize xml parser" << dendl;
      op_ret = -EINVAL;
    }

    bufferlist data;
    // 将角色名和操作参数留在原始请求体中传递。
    s->info.args.remove("RoleName");
    s->info.args.remove("Action");
    s->info.args.remove("Version");

    // 转发被拒绝时保留主区错误，不删除本区角色。
    op_ret = forward_iam_request_to_master(this, site, s->user->get_info(),
                                           bl_post_body, parser, s->info, s->err, y);
    if (op_ret < 0) {
      ldpp_dout(this, 0) << "forward_iam_request_to_master returned ret=" << op_ret << dendl;
      return;
    }
  }

  // 写冲突时清除旧版本并按 ID 重读，最多再试十次，仍冲突则返回并发修改错误。
  op_ret = retry_raced_role_write(this, y, role.get(),
      [this, y, &site] {
        // 每次重试都以最新角色重新判断主区删除条件。
        if (site.is_meta_master()) {
          // only check on the master zone. if a forwarded DeleteRole request
          // succeeds on the master zone, it needs to succeed here too
          const auto& info = role->get_info();
          // 内联策略或托管策略关联只要还剩一项就拒绝删除。
          if (!info.perm_policy_map.empty() ||
              !info.managed_policies.arns.empty()) {
            s->err.message = "The role cannot be deleted until all role policies are removed";
            return -ERR_DELETE_CONFLICT;
          }
        }
        // 将删除结果交给重试器，只有版本冲突会触发重新读取。
        return role->delete_obj(s, y);
      });

  // 这里处理执行期间消失的角色，与初始化时就找不到角色的路径不同。
  if (op_ret == -ENOENT) {
    //Role has been deleted since metadata from master has synced up
    // 非主区已完成转发，可把本地缺失视为删除已同步。
    if (!site.is_meta_master()) {
      op_ret = 0;
    } else {
      // 主区没有先前的转发成功依据，仍报告角色不存在。
      op_ret = -ERR_NO_ROLE_FOUND;
    }
  }
  // 成功响应仅回传本次请求编号。
  if (!op_ret) {
    s->formatter->open_object_section("DeleteRoleResponse");
    s->formatter->open_object_section("ResponseMetadata");
    s->formatter->dump_string("RequestId", s->trans_id);
    s->formatter->close_section();
    s->formatter->close_section();
  }
}

// 读取角色详情前先按身份确定可查找的名称范围。
int RGWGetRole::init_processing(optional_yield y)
{
  role_name = s->info.args.get("RoleName");
  // 名称校验失败时不发起角色读取。
  if (!validate_iam_role_name(role_name, s->err.message)) {
    return -EINVAL;
  }

  // 账户身份使用账户编号区分不同账户的同名角色。
  if (const auto& account = s->auth.identity->get_account(); account) {
    account_id = account->id;
  }
  // 保存查到的角色及其实际 ARN，随后才会检查读取权限。
  return load_role(this, y, driver, account_id, s->user->get_tenant(),
                   role_name, role, resource, s->err.message);
}

// 授权后直接使用初始化时读取的角色快照生成结果。
void RGWGetRole::execute(optional_yield y)
{
  s->formatter->open_object_section("GetRoleResponse");
  s->formatter->open_object_section("GetRoleResult");
  s->formatter->open_object_section("Role");
  // 详情与创建回包使用同一组字段，不在这里枚举策略关联。
  dump_iam_role(role->get_info(), s->formatter);
  s->formatter->close_section();
  s->formatter->close_section();
  s->formatter->open_object_section("ResponseMetadata");
  s->formatter->dump_string("RequestId", s->trans_id);
  s->formatter->close_section();
  s->formatter->close_section();
}

// 准备替换决定谁能扮演该角色的信任文档。
int RGWModifyRoleTrustPolicy::init_processing(optional_yield y)
{
  role_name = s->info.args.get("RoleName");
  // 先限制目标名称，再检查新文档。
  if (!validate_iam_role_name(role_name, s->err.message)) {
    return -EINVAL;
  }

  trust_policy = s->info.args.get("PolicyDocument");
  // 此接口要求 PolicyDocument，空内容不能用于清除信任策略。
  if (trust_policy.empty()) {
    s->err.message = "Missing required element PolicyDocument";
    return -EINVAL;
  }

  JSONParser p;
  // 此处只检查 JSON 能否解析，创建路径还会构造 IAM 策略。
  if (!p.parse(trust_policy)) {
    ldpp_dout(this, 20) << "ERROR: failed to parse assume role policy doc" << dendl;
    return -ERR_MALFORMED_DOC;
  }

  // 从已认证身份取得角色所属账户。
  if (const auto& account = s->auth.identity->get_account(); account) {
    account_id = account->id;
  }
  // 读取现有角色以确定修改权限对应的资源。
  return load_role(this, y, driver, account_id, s->user->get_tenant(),
                   role_name, role, resource, s->err.message);
}

// 将信任策略替换请求转发到主区，再更新本地角色。
void RGWModifyRoleTrustPolicy::execute(optional_yield y)
{
  const rgw::SiteConfig& site = *s->penv.site;
  // 非主区在写入前准备主区回包解析器。
  if (!site.is_meta_master()) {
    RGWXMLDecoder::XMLParser parser;
    // 解析器不可用时直接返回，避免发送无法处理结果的修改。
    if (!parser.init()) {
      ldpp_dout(this, 0) << "ERROR: failed to initialize xml parser" << dendl;
      op_ret = -EINVAL;
      return;
    }

    bufferlist data;
    // 查询参数中去掉已包含在表单中的角色名和文档等字段。
    s->info.args.remove("RoleName");
    s->info.args.remove("PolicyDocument");
    s->info.args.remove("Action");
    s->info.args.remove("Version");

    // 使用原始请求体传递新策略，转发失败就停止本地更新。
    op_ret = forward_iam_request_to_master(this, site, s->user->get_info(),
                                           bl_post_body, parser, s->info, s->err, y);
    if (op_ret < 0) {
      ldpp_dout(this, 20) << "ERROR: forward_iam_request_to_master failed with error code: " << op_ret << dendl;
      return;
    }
  }

  // 冲突重读后在新版本上重新应用同一份信任文档。
  op_ret = retry_raced_role_write(this, y, role.get(),
      [this, y] {
        // 仅替换信任策略，保留角色已有的权限策略。
        role->update_trust_policy(trust_policy);
        constexpr bool exclusive = false;
        // 允许更新已有对象，版本冲突交给外层重试。
        return role->store_info(this, exclusive, y);
      });

  // 此处不检查写入结果就构造响应，最终状态仍取决于 op_ret。
  s->formatter->open_object_section("UpdateAssumeRolePolicyResponse");
  s->formatter->open_object_section("ResponseMetadata");
  s->formatter->dump_string("RequestId", s->trans_id);
  s->formatter->close_section();
  s->formatter->close_section();
}

// 准备角色列表的筛选条件、分页位置和集合级授权资源。
int RGWListRoles::init_processing(optional_yield y)
{
  // 路径前缀用于过滤，标记由上一页返回并原样交给后端。
  path_prefix = s->info.args.get("PathPrefix");
  marker = s->info.args.get("Marker");

  // 缺省沿用成员初值一百，显式参数按整数解析。
  int r = s->info.args.get_int("MaxItems", &max_items, max_items);
  // 这里拒绝解析错误和超过一千的值，没有显式检查正数下限。
  if (r < 0 || max_items > 1000) {
    s->err.message = "Invalid value for MaxItems";
    return -EINVAL;
  }

  // 只有账户所有者才会设置账户列表的查找范围。
  if (const auto* id = std::get_if<rgw_account_id>(&s->owner.id); id) {
    account_id = *id;
  }

  // 集合操作把资源名留空，不把路径筛选条件当作单个角色名称。
  const std::string resource_name = "";
  const rgw::ARN arn{resource_name, "role", account_id, true};
  resource = arn;

  return 0;
}

// 根据所有者范围选择列表接口，统一按后端返回的标记分页。
void RGWListRoles::execute(optional_yield y)
{
  rgw::sal::RoleList listing;
  // 有账户编号时从账户索引查询这一页。
  if (!account_id.empty()) {
    // list roles from the account
    op_ret = driver->list_account_roles(this, y, account_id, path_prefix,
                                        marker, max_items, listing);
  } else {
    // list roles from the tenant
    // 传统租户使用认证身份的租户名，并沿用相同的分页参数。
    op_ret = driver->list_roles(this, y, s->auth.identity->get_tenant(),
                                path_prefix, marker, max_items, listing);
  }

  // 列举失败时不把空列表当成成功结果。
  if (op_ret == 0) {
    s->formatter->open_object_section("ListRolesResponse");
    s->formatter->open_object_section("ListRolesResult");
    s->formatter->open_array_section("Roles");
    // 每个返回的角色作为独立成员编码。
    for (const auto& info : listing.roles) {
      encode_json("member", info, s->formatter);
    }
    s->formatter->close_section(); // Roles

    // 是否截断取决于续页标记，不能仅根据本页条数判断。
    const bool truncated = !listing.next_marker.empty();
    encode_json("IsTruncated", truncated, s->formatter);
    // 还有下一页时才返回客户端可复用的标记。
    if (truncated) {
      encode_json("Marker", listing.next_marker, s->formatter);
    }

    s->formatter->close_section(); // ListRolesResult
    s->formatter->open_object_section("ResponseMetadata");
    s->formatter->dump_string("RequestId", s->trans_id);
    s->formatter->close_section(); // ResponseMetadata
    s->formatter->close_section(); // ListRolesResponse
  }
}

// 写入内联权限策略前，按角色所属范围解析策略文档。
int RGWPutRolePolicy::init_processing(optional_yield y)
{
  role_name = s->info.args.get("RoleName");
  // 角色名用于定位资源，策略名只在该角色内部生效。
  if (!validate_iam_role_name(role_name, s->err.message)) {
    return -EINVAL;
  }

  policy_name = s->info.args.get("PolicyName");
  perm_policy = s->info.args.get("PolicyDocument");

  // 缺少名称就无法选择要新增或覆盖的策略条目。
  if (policy_name.empty()) {
    s->err.message = "Missing required element PolicyName";
    return -EINVAL;
  }
  // 空文档按缺少参数处理，删除另有操作。
  if (perm_policy.empty()) {
    s->err.message = "Missing required element PolicyDocument";
    return -EINVAL;
  }

  // 从认证身份选择账户范围，未设置时沿用租户模式。
  if (const auto& account = s->auth.identity->get_account(); account) {
    account_id = account->id;
  }
  // 先取得角色元数据，才能确定解析策略时使用的租户限制。
  int r = load_role(this, y, driver, account_id, s->user->get_tenant(),
                    role_name, role, resource, s->err.message);
  // 查找失败直接上交，避免在未加载的对象上读取租户。
  if (r < 0) {
    return r;
  }

  try {
    // non-account identity policy is restricted to the current tenant
    const RGWRoleInfo& info = role->get_info();
    // 账户角色传空指针，传统角色则把策略限制在角色租户内。
    const std::string* policy_tenant = account_id.empty() ? &info.tenant : nullptr;
    // 试解析权限文档，并采用当前配置中的主体校验规则。
    const rgw::IAM::Policy p(
      s->cct, policy_tenant, perm_policy,
      s->cct->_conf.get_val<bool>("rgw_policy_reject_invalid_principals"));
  }
  // 解析失败时回传具体原因，不进入策略写入阶段。
  catch (rgw::IAM::PolicyParseException& e) {
    ldpp_dout(this, 20) << "failed to parse policy: " << e.what() << dendl;
    s->err.message = e.what();
    return -ERR_MALFORMED_DOC;
  }
  return 0;
}

// 把具名内联策略写入角色元数据。
void RGWPutRolePolicy::execute(optional_yield y)
{
  const rgw::SiteConfig& site = *s->penv.site;
  // 非主区先请求主区执行同一项策略变更。
  if (!site.is_meta_master()) {
    RGWXMLDecoder::XMLParser parser;
    // 无法初始化主区响应解析器时不发起转发。
    if (!parser.init()) {
      ldpp_dout(this, 0) << "ERROR: failed to initialize xml parser" << dendl;
      op_ret = -EINVAL;
      return;
    }

    bufferlist data;
    // 清理重复的查询字段，策略正文仍由原始表单携带。
    s->info.args.remove("RoleName");
    s->info.args.remove("PolicyName");
    s->info.args.remove("PolicyDocument");
    s->info.args.remove("Action");
    s->info.args.remove("Version");

    // 转发失败时不改动本地权限策略映射。
    op_ret = forward_iam_request_to_master(this, site, s->user->get_info(),
                                           bl_post_body, parser, s->info, s->err, y);
    if (op_ret < 0) {
      ldpp_dout(this, 20) << "ERROR: forward_iam_request_to_master failed with error code: " << op_ret << dendl;
      return;
    }
  }

  // 遇到并发修改时重新加载角色，保留其他策略的并发变化。
  op_ret = retry_raced_role_write(this, y, role.get(),
      [this, y] {
        // 用策略名设置文档，同名写入替换原内容。
        role->set_perm_policy(policy_name, perm_policy);
        constexpr bool exclusive = false;
        // 更新整个角色记录，存储结果决定是否重试或回包。
        return role->store_info(this, exclusive, y);
      });

  // 写入成功后仅生成请求元数据，不回显策略正文。
  if (op_ret == 0) {
    s->formatter->open_object_section("PutRolePolicyResponse");
    s->formatter->open_object_section("ResponseMetadata");
    s->formatter->dump_string("RequestId", s->trans_id);
    s->formatter->close_section();
    s->formatter->close_section();
  }
}

// 准备按角色名和策略名查询一份内联文档。
int RGWGetRolePolicy::init_processing(optional_yield y)
{
  role_name = s->info.args.get("RoleName");
  // 目标角色名不合法时无需访问存储。
  if (!validate_iam_role_name(role_name, s->err.message)) {
    return -EINVAL;
  }

  policy_name = s->info.args.get("PolicyName");
  // 必须给出策略名，不能用空名请求全部策略。
  if (policy_name.empty()) {
    s->err.message = "Missing required element PolicyName";
    return -EINVAL;
  }

  // 有账户时在该账户中定位角色。
  if (const auto& account = s->auth.identity->get_account(); account) {
    account_id = account->id;
  }
  // 先按角色资源鉴权，执行时再查角色内部的策略名。
  return load_role(this, y, driver, account_id, s->user->get_tenant(),
                   role_name, role, resource, s->err.message);
}

// 从已加载的角色中读取指定内联策略。
void RGWGetRolePolicy::execute(optional_yield y)
{
  string perm_policy;
  // 文档写入本地变量，供成功响应按原内容输出。
  op_ret = role->get_role_policy(this, policy_name, perm_policy);
  // 此处缺少的是策略条目，转换为实体不存在错误。
  if (op_ret == -ENOENT) {
    op_ret = -ERR_NO_SUCH_ENTITY;
  }

  // 查询成功才连同角色名和策略名回传文档。
  if (op_ret == 0) {
    s->formatter->open_object_section("GetRolePolicyResponse");
    s->formatter->open_object_section("GetRolePolicyResult");
    s->formatter->dump_string("PolicyName", policy_name);
    s->formatter->dump_string("RoleName", role_name);
    s->formatter->dump_string("PolicyDocument", perm_policy);
    s->formatter->close_section();
    s->formatter->open_object_section("ResponseMetadata");
    s->formatter->dump_string("RequestId", s->trans_id);
    s->formatter->close_section();
    s->formatter->close_section();
  }
}

// 为列举内联策略加载所属角色及鉴权资源。
int RGWListRolePolicies::init_processing(optional_yield y)
{
  role_name = s->info.args.get("RoleName");
  // 校验角色名，列表请求不需要单独的策略名。
  if (!validate_iam_role_name(role_name, s->err.message)) {
    return -EINVAL;
  }

  // 使用身份携带的账户编号限定查找范围。
  if (const auto& account = s->auth.identity->get_account(); account) {
    account_id = account->id;
  }
  // 保留角色快照以便授权后枚举其中的策略。
  return load_role(this, y, driver, account_id, s->user->get_tenant(),
                   role_name, role, resource, s->err.message);
}

// 返回内联策略名称列表，不展开各自的权限文档。
void RGWListRolePolicies::execute(optional_yield y)
{
  // 从角色内部的策略映射取得名称集合。
  std::vector<string> policy_names = role->get_role_policy_names();
  s->formatter->open_object_section("ListRolePoliciesResponse");
  s->formatter->open_object_section("ListRolePoliciesResult");
  s->formatter->open_array_section("PolicyNames");
  // 逐个输出名称，托管策略关联由另一个操作列举。
  for (const auto& it : policy_names) {
    s->formatter->dump_string("member", it);
  }
  s->formatter->close_section();
  s->formatter->close_section();
  s->formatter->open_object_section("ResponseMetadata");
  s->formatter->dump_string("RequestId", s->trans_id);
  s->formatter->close_section();
  s->formatter->close_section();
}

// 删除内联策略前定位包含该条目的角色。
int RGWDeleteRolePolicy::init_processing(optional_yield y)
{
  role_name = s->info.args.get("RoleName");
  // 校验角色名称后再选择要删除的策略。
  if (!validate_iam_role_name(role_name, s->err.message)) {
    return -EINVAL;
  }

  policy_name = s->info.args.get("PolicyName");
  // 缺少具体策略名时拒绝删除。
  if (policy_name.empty()) {
    s->err.message = "Missing required element PolicyName";
    return -EINVAL;
  }

  // 用认证身份的账户区分同名角色。
  if (const auto& account = s->auth.identity->get_account(); account) {
    account_id = account->id;
  }
  // 加载目标及版本，后续删除只修改它的策略映射。
  return load_role(this, y, driver, account_id, s->user->get_tenant(),
                   role_name, role, resource, s->err.message);
}

// 在主区确认删除后，从本区角色记录移除指定内联策略。
void RGWDeleteRolePolicy::execute(optional_yield y)
{
  const rgw::SiteConfig& site = *s->penv.site;
  // 非主区也要保留原始表单以转发删除请求。
  if (!site.is_meta_master()) {
    RGWXMLDecoder::XMLParser parser;
    // 解析器初始化失败时提前结束，尚未发出删除请求。
    if (!parser.init()) {
      ldpp_dout(this, 0) << "ERROR: failed to initialize xml parser" << dendl;
      op_ret = -EINVAL;
      return;
    }

    bufferlist data;
    // 从查询参数剔除表单已携带的角色和策略选择条件。
    s->info.args.remove("RoleName");
    s->info.args.remove("PolicyName");
    s->info.args.remove("Action");
    s->info.args.remove("Version");

    // 转发失败保留主区错误，不继续修改本地记录。
    op_ret = forward_iam_request_to_master(this, site, s->user->get_info(),
                                           bl_post_body, parser, s->info, s->err, y);
    if (op_ret < 0) {
      ldpp_dout(this, 20) << "ERROR: forward_iam_request_to_master failed with error code: " << op_ret << dendl;
      return;
    }
  }

  // 每次冲突重读后都要重新查找并删除该名称。
  op_ret = retry_raced_role_write(this, y, role.get(),
      [this, y, &site] {
        // 先修改内存中的策略集合，成功后才需要写回。
        int r = role->delete_policy(this, policy_name);
        // 未找到策略时要区分主区真实缺失和本区已同步删除。
        if (r == -ENOENT) {
          // 非主区按转发成功处理，不必再写一次空变更。
          if (!site.is_meta_master()) {
            return 0; // delete succeeded on the master
          }
          // 主区向请求者说明缺少的是指定策略名。
          s->err.message = "The requested PolicyName was not found";
          return -ERR_NO_SUCH_ENTITY;
        }
        // 仅在删除成功时持久化，其他错误直接交回重试器。
        if (r == 0) {
          constexpr bool exclusive = false;
          // 允许覆盖当前角色记录，继续检查读取时的版本。
          r = role->store_info(this, exclusive, y);
        }
        return r;
      });

  // 成功分支只输出请求编号。
  if (op_ret == 0) {
    s->formatter->open_object_section("DeleteRolePolicyResponse");
    s->formatter->open_object_section("ResponseMetadata");
    s->formatter->dump_string("RequestId", s->trans_id);
    s->formatter->close_section();
    s->formatter->close_section();
  }
}

// 将本次追加的标签解析到请求对象，随后加载目标角色。
int RGWTagRole::init_processing(optional_yield y)
{
  role_name = s->info.args.get("RoleName");
  // 角色名校验失败时跳过整批标签解析。
  if (!validate_iam_role_name(role_name, s->err.message)) {
    return -EINVAL;
  }

  // 解析所有编号键值对，数量不匹配时沿用解析器的说明。
  int r = parse_tags(this, s->info.args.get_params(), tags, s->err.message);
  if (r < 0) {
    return r;
  }

  // 使用调用身份的账户范围定位打标签的对象。
  if (const auto& account = s->auth.identity->get_account(); account) {
    account_id = account->id;
  }
  // 保存原有标签所在的角色快照，合并时还需检查总数。
  return load_role(this, y, driver, account_id, s->user->get_tenant(),
                   role_name, role, resource, s->err.message);
}

// 将本批标签合入现有角色并写回。
void RGWTagRole::execute(optional_yield y)
{
  const rgw::SiteConfig& site = *s->penv.site;
  // 非主区先转发标签变更，失败时不在本区合并。
  if (!site.is_meta_master()) {
    RGWXMLDecoder::XMLParser parser;
    // 主区响应解析器初始化失败时返回参数错误。
    if (!parser.init()) {
      ldpp_dout(this, 0) << "ERROR: failed to initialize xml parser" << dendl;
      op_ret = -EINVAL;
      return;
    }

    bufferlist data;
    // 删除表单中已有的固定查询字段。
    s->info.args.remove("RoleName");
    s->info.args.remove("Action");
    s->info.args.remove("Version");
    auto& val_map = s->info.args.get_params();
    // 遍历剩余参数，只处理以标签成员前缀开头的字段。
    for (auto it = val_map.begin(); it!= val_map.end(); it++) {
      if (it->first.find("Tags.member.") == 0) {
        // 擦除使当前迭代器失效，循环尾仍会对它递增。
        val_map.erase(it);
      }
    }

    // 原始请求体保留标签参数，主区错误由转发调用传回。
    op_ret = forward_iam_request_to_master(this, site, s->user->get_info(),
                                           bl_post_body, parser, s->info, s->err, y);
    if (op_ret < 0) {
      ldpp_dout(this, 20) << "ERROR: forward_iam_request_to_master failed with error code: " << op_ret << dendl;
      return;
    }
  }

  // 版本冲突后在重读的标签集合上重新合并并检查上限。
  op_ret = retry_raced_role_write(this, y, role.get(),
      [this, y] {
        // 逐对追加后若总数超过五十则返回错误，不写回本次内存修改。
        int r = role->set_tags(this, tags);
        // 只有合并成功才更新已有角色的元数据。
        if (r == 0) {
          constexpr bool exclusive = false;
          // 将存储层版本冲突交给外层重试器。
          r = role->store_info(this, exclusive, y);
        }
        return r;
      });

  // 仅在最终写入成功后构造标签更新响应。
  if (op_ret == 0) {
    s->formatter->open_object_section("TagRoleResponse");
    s->formatter->open_object_section("ResponseMetadata");
    s->formatter->dump_string("RequestId", s->trans_id);
    s->formatter->close_section();
    s->formatter->close_section();
  }
}

// 为读取标签加载指定角色的当前元数据。
int RGWListRoleTags::init_processing(optional_yield y)
{
  role_name = s->info.args.get("RoleName");
  // 拒绝不合法的角色名称，避免无效查找。
  if (!validate_iam_role_name(role_name, s->err.message)) {
    return -EINVAL;
  }

  // 账户身份只在自身账户范围内查找角色。
  if (const auto& account = s->auth.identity->get_account(); account) {
    account_id = account->id;
  }
  // 按存储中的角色路径确定标签读取权限对应的 ARN。
  return load_role(this, y, driver, account_id, s->user->get_tenant(),
                   role_name, role, resource, s->err.message);
}

// 用已授权角色的标签快照构造列表响应。
void RGWListRoleTags::execute(optional_yield y)
{
  // 标签集合为空时访问器返回未设置的可选值。
  boost::optional<multimap<string,string>> tag_map = role->get_tags();
  s->formatter->open_object_section("ListRoleTagsResponse");
  s->formatter->open_object_section("ListRoleTagsResult");
  // 没有标签时省略整个数组，仍返回响应元数据。
  if (tag_map) {
    s->formatter->open_array_section("Tags");
    // 每条映射独立编码，保留同名键对应的各个值。
    for (const auto& it : tag_map.get()) {
      s->formatter->open_object_section("Key");
      encode_json("Key", it.first, s->formatter);
      s->formatter->close_section();
      s->formatter->open_object_section("Value");
      encode_json("Value", it.second, s->formatter);
      s->formatter->close_section();
    }
    s->formatter->close_section();
  }
  s->formatter->close_section();
  s->formatter->open_object_section("ResponseMetadata");
  s->formatter->dump_string("RequestId", s->trans_id);
  s->formatter->close_section();
  s->formatter->close_section();
}

// 从请求参数收集待移除的键名，并加载目标角色。
int RGWUntagRole::init_processing(optional_yield y)
{
  role_name = s->info.args.get("RoleName");
  // 先排除非法角色名，再读取标签键集合。
  if (!validate_iam_role_name(role_name, s->err.message)) {
    return -EINVAL;
  }

  const auto& params = s->info.args.get_params();
  const std::string prefix = "TagKeys.member.";
  // 下界指向首个不小于前缀的名称，未必具有这个前缀。
  if (auto l = params.lower_bound(prefix); l != params.end()) {
    // copy matching values into untag vector
    // 上下界使用同一字符串，只覆盖精确等于前缀的项，带编号的键在区间外。
    std::transform(l, params.upper_bound(prefix), std::back_inserter(untag),
        [] (const std::pair<const std::string, std::string>& p) {
          // 参数值才是要从角色中移除的标签名。
          return p.second;
        });
  }

  // 用当前身份所属账户限定目标角色。
  if (const auto& account = s->auth.identity->get_account(); account) {
    account_id = account->id;
  }
  // 取得角色及版本，为后续按键删除准备快照。
  return load_role(this, y, driver, account_id, s->user->get_tenant(),
                   role_name, role, resource, s->err.message);
}

// 先协调主区，再将待删键应用到本区角色。
void RGWUntagRole::execute(optional_yield y)
{
  const rgw::SiteConfig& site = *s->penv.site;
  // 非主区需要接收主区对本次删除的处理结果。
  if (!site.is_meta_master()) {
    RGWXMLDecoder::XMLParser parser;
    // 解析器不可用时在转发前停止。
    if (!parser.init()) {
      ldpp_dout(this, 0) << "ERROR: failed to initialize xml parser" << dendl;
      op_ret = -EINVAL;
      return;
    }

    bufferlist data;
    // 将固定操作字段从查询参数中移除，保留表单原文。
    s->info.args.remove("RoleName");
    s->info.args.remove("Action");
    s->info.args.remove("Version");
    auto& params = s->info.args.get_params();
    // 与取值时相同，擦除区间仅覆盖等于前缀本身的参数名。
    if (auto l = params.lower_bound("TagKeys.member."); l != params.end()) {
      params.erase(l, params.upper_bound("TagKeys.member."));
    }

    // 主区转发失败时不尝试删除本区标签。
    op_ret = forward_iam_request_to_master(this, site, s->user->get_info(),
                                           bl_post_body, parser, s->info, s->err, y);
    if (op_ret < 0) {
      ldpp_dout(this, 20) << "ERROR: forward_iam_request_to_master failed with error code: " << op_ret << dendl;
      return;
    }
  }

  // 版本冲突后对最新角色重新应用相同的键列表。
  op_ret = retry_raced_role_write(this, y, role.get(),
      [this, y] {
        // 按键移除全部同名条目，键列表为空也会继续写回。
        role->erase_tags(untag);
        constexpr bool exclusive = false;
        // 覆盖已有角色记录，返回值决定重试或结束。
        return role->store_info(this, exclusive, y);
      });

  // 更新成功后生成移除标签的响应元数据。
  if (op_ret == 0) {
    s->formatter->open_object_section("UntagRoleResponse");
    s->formatter->open_object_section("ResponseMetadata");
    s->formatter->dump_string("RequestId", s->trans_id);
    s->formatter->close_section();
    s->formatter->close_section();
  }
}

// 读取角色属性变更，保留描述未提供与显式清空的区别。
int RGWUpdateRole::init_processing(optional_yield y)
{
  role_name = s->info.args.get("RoleName");
  // 先验证要更新的角色名称。
  if (!validate_iam_role_name(role_name, s->err.message)) {
    return -EINVAL;
  }

  // 使用可选值让空字符串也能作为一次明确的修改。
  description = s->info.args.get_optional("Description");
  // 仅在提交了描述时检查一千字节上限。
  if (description && description->size() > 1000) {
    s->err.message = "Description exceeds maximum length of 1000 characters.";
    return -EINVAL;
  }

  // 会话上限保留为字符串，转换和范围检查留到执行阶段。
  max_session_duration = s->info.args.get("MaxSessionDuration");

  // 根据认证身份选择账户范围。
  if (const auto& account = s->auth.identity->get_account(); account) {
    account_id = account->id;
  }
  // 加载待修改的角色和鉴权所需的实际路径。
  return load_role(this, y, driver, account_id, s->user->get_tenant(),
                   role_name, role, resource, s->err.message);
}

// 在角色记录上应用描述和会话时长变更。
void RGWUpdateRole::execute(optional_yield y)
{
  const rgw::SiteConfig& site = *s->penv.site;
  // 非主区先向主区提交属性变更。
  if (!site.is_meta_master()) {
    RGWXMLDecoder::XMLParser parser;
    // 无法准备主区响应解析器时不进行本地修改。
    if (!parser.init()) {
      ldpp_dout(this, 0) << "ERROR: failed to initialize xml parser" << dendl;
      op_ret = -EINVAL;
      return;
    }

    bufferlist data;
    // 清理角色名、时长和操作字段，此处未移除描述参数。
    s->info.args.remove("RoleName");
    s->info.args.remove("MaxSessionDuration");
    s->info.args.remove("Action");
    s->info.args.remove("Version");

    // 传递原始表单，转发错误阻止后续写回。
    op_ret = forward_iam_request_to_master(this, site, s->user->get_info(),
                                           bl_post_body, parser, s->info, s->err, y);
    if (op_ret < 0) {
      ldpp_dout(this, 20) << "ERROR: forward_iam_request_to_master failed with error code: " << op_ret << dendl;
      return;
    }
  }

  // 写入发生版本冲突时，回调会在重读后的角色上再次执行。
  op_ret = retry_raced_role_write(this, y, role.get(),
      [this, y] {
        // 缺省描述保持原值，显式传空则清空。
        if (description) {
          // 首轮移走字符串后，重试时可选值仍在但内容可能已经改变。
          role->get_info().description = std::move(*description);
        }
        // 空时长会重置为最小值，非空字符串按秒转换。
        role->update_max_session_duration(max_session_duration);
        // 角色上限必须在三千六百到四万三千二百秒之间。
        if (!role->validate_max_session_duration(this)) {
          return -EINVAL;
        }

        constexpr bool exclusive = false;
        // 校验通过后才以更新模式写回角色信息。
        return role->store_info(this, exclusive, y);
      });

  // 只有写入结果为零才构造更新响应。
  if (op_ret == 0) {
    s->formatter->open_object_section("UpdateRoleResponse");
    s->formatter->open_object_section("UpdateRoleResult");
    s->formatter->open_object_section("ResponseMetadata");
    s->formatter->dump_string("RequestId", s->trans_id);
    s->formatter->close_section();
    s->formatter->close_section();
  }
}

// 托管策略关联接口共用参数长度检查，策略是否存在另行判断。
static bool validate_policy_arn(const std::string& arn, std::string& err)
{
  // 缺少参数时给出与长度越界不同的错误说明。
  if (arn.empty()) {
    err = "Missing required element PolicyArn";
    return false;
  }

  // 拒绝超过两千零四十八字节的策略标识。
  if (arn.size() > 2048) {
    err = "PolicyArn must be at most 2048 characters long";
    return false;
  }

  // 下限为二十字节，通过长度检查并不代表能解析出策略。
  if (arn.size() < 20) {
    err = "PolicyArn must be at least 20 characters long";
    return false;
  }

  return true;
}

// 为账户角色附加托管策略引用，角色记录只保存 ARN。
class RGWAttachRolePolicy_IAM : public RGWRestRole {
  // 原始请求体供非主区转发附加操作。
  bufferlist bl_post_body;
  // 在账户内查找角色的名称。
  std::string role_name;
  // 待解析并加入关联集合的策略标识。
  std::string policy_arn;
  // 独占持有已加载的角色，冲突时在同一对象内刷新版本。
  std::unique_ptr<rgw::sal::RGWRole> role;
public:
  // 将附加动作与角色管理写能力绑定。
  explicit RGWAttachRolePolicy_IAM(const bufferlist& bl_post_body)
    : RGWRestRole(rgw::IAM::iamAttachRolePolicy, RGW_CAP_WRITE),
      bl_post_body(bl_post_body) {}
  // 检查账户和请求字段并准备角色资源。
  int init_processing(optional_yield y) override;
  // 验证托管策略后按集合语义添加引用。
  void execute(optional_yield y) override;
  // 提供附加操作的请求名称。
  const char* name() const override { return "attach_role_policy"; }
  // 用独立操作类型区分托管策略关联与内联写入。
  RGWOpType get_type() override { return RGW_OP_ATTACH_ROLE_POLICY; }
};

// 附加策略前先限制调用身份，再加载目标角色。
int RGWAttachRolePolicy_IAM::init_processing(optional_yield y)
{
  // managed policy is only supported for account users. adding them to
  // non-account users would give blanket permissions to all buckets
  // 非账户身份直接返回方法不允许，避免扩大权限范围。
  if (!s->auth.identity->get_account()) {
    s->err.message = "Managed policies are only supported for account users";
    return -ERR_METHOD_NOT_ALLOWED;
  }

  role_name = s->info.args.get("RoleName");
  // 账户内的目标名称也必须满足 IAM 命名规则。
  if (!validate_iam_role_name(role_name, s->err.message)) {
    return -EINVAL;
  }

  policy_arn = s->info.args.get("PolicyArn");
  // 缺失或长度越界在转发前返回参数错误。
  if (!validate_policy_arn(policy_arn, s->err.message)) {
    return -EINVAL;
  }

  // 取已通过检查的账户编号参与角色查找。
  if (const auto& account = s->auth.identity->get_account(); account) {
    account_id = account->id;
  }
  // 鉴权目标是要修改的角色，策略 ARN 是待写入的关联值。
  return load_role(this, y, driver, account_id, s->user->get_tenant(),
                   role_name, role, resource, s->err.message);
}

// 核实策略可用后把引用写入角色的托管策略集合。
void RGWAttachRolePolicy_IAM::execute(optional_yield y)
{
  const rgw::SiteConfig& site = *s->penv.site;
  // 非主区先向主区提交关联请求。
  if (!site.is_meta_master()) {
    RGWXMLDecoder::XMLParser parser;
    // 主区响应解析器不可用时不发起请求。
    if (!parser.init()) {
      ldpp_dout(this, 0) << "ERROR: failed to initialize xml parser" << dendl;
      op_ret = -EINVAL;
      return;
    }

    bufferlist data;
    // 剔除查询中的角色和策略标识，原始表单仍包含两者。
    s->info.args.remove("RoleName");
    s->info.args.remove("PolicyArn");
    s->info.args.remove("Action");
    s->info.args.remove("Version");

    // 转发失败时不继续本区的策略查找和关联写入。
    op_ret = forward_iam_request_to_master(this, site, s->user->get_info(),
                                           bl_post_body, parser, s->info, s->err, y);
    if (op_ret < 0) {
      ldpp_dout(this, 20) << "ERROR: forward_iam_request_to_master failed with error code: " << op_ret << dendl;
      return;
    }
  }

  try {
    // make sure the policy exists
    // 在当前区域按 ARN 查找托管策略，未知标识不能加入集合。
    if (!rgw::IAM::get_managed_policy(s->cct, policy_arn)) {
      // 此分支直接赋正的实体错误常量，与下方解析错误的负号不同。
      op_ret = ERR_NO_SUCH_ENTITY;
      s->err.message = "The requested PolicyArn is not recognized";
      return;
    }
  // 区分策略存在但解析失败与找不到策略两种情况。
  } catch (rgw::IAM::PolicyParseException& e) {
    ldpp_dout(this, 5) << "failed to parse policy: " << e.what() << dendl;
    s->err.message = e.what();
    op_ret = -ERR_MALFORMED_DOC;
    return;
  }

  // 版本变化后重读角色，重新判断关联是否已存在。
  op_ret = retry_raced_role_write(this, y, role.get(),
      [this, y] {
        // insert the policy arn. if it's already there, just return success
        auto &policies = role->get_info().managed_policies;
        // 集合已有相同 ARN 时直接成功，不额外写入角色。
        if (!policies.arns.insert(policy_arn).second) {
          return 0;
        }
        constexpr bool exclusive = false;
        // 仅新增关联时才更新已有的角色元数据。
        return role->store_info(this, exclusive, y);
      });

  // 首次附加与重复附加复用同一个成功响应。
  if (op_ret == 0) {
    s->formatter->open_object_section_in_ns("AttachRolePolicyResponse", RGW_REST_IAM_XMLNS);
    s->formatter->open_object_section("ResponseMetadata");
    s->formatter->dump_string("RequestId", s->trans_id);
    s->formatter->close_section();
    s->formatter->close_section();
  }
}

// 从账户角色上解除一条托管策略关联。
class RGWDetachRolePolicy_IAM : public RGWRestRole {
  // 保存原表单，供主区按相同参数解除关联。
  bufferlist bl_post_body;
  // 在账户范围内定位要修改的角色。
  std::string role_name;
  // 用完整 ARN 精确匹配已有引用。
  std::string policy_arn;
  // 持有执行和冲突重试共用的角色对象。
  std::unique_ptr<rgw::sal::RGWRole> role;
public:
  // 为解除关联选择独立的 IAM 动作和管理写能力。
  explicit RGWDetachRolePolicy_IAM(const bufferlist& bl_post_body)
    : RGWRestRole(rgw::IAM::iamDetachRolePolicy, RGW_CAP_WRITE),
      bl_post_body(bl_post_body) {}
  // 验证账户、角色名及待移除的 ARN。
  int init_processing(optional_yield y) override;
  // 从角色的关联集合删除匹配项并写回。
  void execute(optional_yield y) override;
  // 标识解除托管策略关联的请求。
  const char* name() const override { return "detach_role_policy"; }
  // 向请求框架报告解除关联操作类型。
  RGWOpType get_type() override { return RGW_OP_DETACH_ROLE_POLICY; }
};

// 检查解除关联的适用范围并确定目标资源。
int RGWDetachRolePolicy_IAM::init_processing(optional_yield y)
{
  // managed policy is only supported for account users. adding them to
  // non-account users would give blanket permissions to all buckets
  // 非账户调用者不能使用托管策略解除接口。
  if (!s->auth.identity->get_account()) {
    s->err.message = "Managed policies are only supported for account users";
    return -ERR_METHOD_NOT_ALLOWED;
  }

  role_name = s->info.args.get("RoleName");
  // 角色名不合法时停止，不查找关联。
  if (!validate_iam_role_name(role_name, s->err.message)) {
    return -EINVAL;
  }

  policy_arn = s->info.args.get("PolicyArn");
  // 这里检查标识的长度，实际匹配以角色保存的值为准。
  if (!validate_policy_arn(policy_arn, s->err.message)) {
    return -EINVAL;
  }

  // 将已认证账户编号用于后续按名称加载。
  if (const auto& account = s->auth.identity->get_account(); account) {
    account_id = account->id;
  }
  // 读取角色和版本，鉴权后才能从中删除关联。
  return load_role(this, y, driver, account_id, s->user->get_tenant(),
                   role_name, role, resource, s->err.message);
}

// 主区确认解除关联后，本区按已存 ARN 更新集合。
void RGWDetachRolePolicy_IAM::execute(optional_yield y)
{
  const rgw::SiteConfig& site = *s->penv.site;
  // 非主区需要先取得主区对解除请求的处理结果。
  if (!site.is_meta_master()) {
    RGWXMLDecoder::XMLParser parser;
    // 无法初始化解析器时不发送解除请求。
    if (!parser.init()) {
      ldpp_dout(this, 0) << "ERROR: failed to initialize xml parser" << dendl;
      op_ret = -EINVAL;
      return;
    }

    bufferlist data;
    // 移除与原始表单重复的角色名和托管策略标识等参数。
    s->info.args.remove("RoleName");
    s->info.args.remove("PolicyArn");
    s->info.args.remove("Action");
    s->info.args.remove("Version");

    // 主区拒绝时保留错误并跳过本区写入。
    op_ret = forward_iam_request_to_master(this, site, s->user->get_info(),
                                           bl_post_body, parser, s->info, s->err, y);
    if (op_ret < 0) {
      ldpp_dout(this, 20) << "ERROR: forward_iam_request_to_master failed with error code: " << op_ret << dendl;
      return;
    }
  }

  // 冲突重读会更换关联集合，每次尝试都要重新查找迭代器。
  op_ret = retry_raced_role_write(this, y, role.get(),
      [this, y, &site] {
        auto &policies = role->get_info().managed_policies;
        // 在当前角色记录中按完整 ARN 查找，无需重新加载策略正文。
        auto p = policies.arns.find(policy_arn);
        // 集合中缺少目标关联时根据区域决定是否报错。
        if (p == policies.arns.end()) {
          // 非主区转发已成功，允许本地同步先移除关联。
          if (!site.is_meta_master()) {
            return 0; // delete succeeded on the master
          }
          // 主区将原本未关联的策略报告为实体不存在。
          s->err.message = "The requested PolicyArn is not attached to the role";
          return -ERR_NO_SUCH_ENTITY;
        }
        // 只删除这条引用，保留托管策略本身。
        policies.arns.erase(p);

        constexpr bool exclusive = false;
        // 允许更新已有记录，若版本冲突则重读后再查关联。
        return role->store_info(this, exclusive, y);
      });

  // 解除成功后返回请求元数据。
  if (op_ret == 0) {
    s->formatter->open_object_section_in_ns("DetachRolePolicyResponse", RGW_REST_IAM_XMLNS);
    s->formatter->open_object_section("ResponseMetadata");
    s->formatter->dump_string("RequestId", s->trans_id);
    s->formatter->close_section();
    s->formatter->close_section();
  }
}

// 枚举账户角色保存的托管策略引用。
class RGWListAttachedRolePolicies_IAM : public RGWRestRole {
  // 目标角色名称来自列表请求。
  std::string role_name;
  // 授权和枚举使用同一份角色快照。
  std::unique_ptr<rgw::sal::RGWRole> role;
public:
  // 列表动作在能力回退路径实际要求写权限。
  RGWListAttachedRolePolicies_IAM()
    : RGWRestRole(rgw::IAM::iamListAttachedRolePolicies, RGW_CAP_WRITE)
  {}
  // 限定账户身份并读取目标角色。
  int init_processing(optional_yield y) override;
  // 输出已关联的 ARN 及可提取的名称。
  void execute(optional_yield y) override;
  // 请求名称用来区分托管列表与内联列表。
  const char* name() const override { return "list_attached_role_policies"; }
  // 为已关联策略列表返回专用操作类型。
  RGWOpType get_type() override { return RGW_OP_LIST_ATTACHED_ROLE_POLICIES; }
};

// 在加载关联列表前验证账户身份和角色名。
int RGWListAttachedRolePolicies_IAM::init_processing(optional_yield y)
{
  // managed policy is only supported for account roles. adding them to
  // non-account roles would give blanket permissions to all buckets
  // 传统租户角色不提供这个列表接口。
  if (!s->auth.identity->get_account()) {
    s->err.message = "Managed policies are only supported for account roles";
    return -ERR_METHOD_NOT_ALLOWED;
  }

  role_name = s->info.args.get("RoleName");
  // 非法名称在访问角色索引前返回。
  if (!validate_iam_role_name(role_name, s->err.message)) {
    return -EINVAL;
  }

  // 提取账户标识以限定角色查找范围。
  if (const auto& account = s->auth.identity->get_account(); account) {
    account_id = account->id;
  }
  // 用角色 ARN 鉴权，执行时无需逐条读取策略对象。
  return load_role(this, y, driver, account_id, s->user->get_tenant(),
                   role_name, role, resource, s->err.message);
}

// 将存储的关联逐项转换为 IAM 列表成员。
void RGWListAttachedRolePolicies_IAM::execute(optional_yield y)
{
  s->formatter->open_object_section_in_ns("ListAttachedRolePoliciesResponse", RGW_REST_IAM_XMLNS);
  s->formatter->open_object_section("ListAttachedRolePoliciesResult");
  s->formatter->open_array_section("AttachedPolicies");
  // 遍历角色中的 ARN 集合，不混入内联策略名称。
  for (const auto& policy : role->get_info().managed_policies.arns) {
    s->formatter->open_object_section("member");
    std::string_view arn = policy;
    // 取第一个斜杠之后的全部内容作为名称，缺少斜杠时只输出 ARN。
    if (auto p = arn.find('/'); p != arn.npos) {
      s->formatter->dump_string("PolicyName", arn.substr(p + 1));
    }
    s->formatter->dump_string("PolicyArn", arn);
    s->formatter->close_section(); // member
  }
  s->formatter->close_section(); // AttachedPolicies
  s->formatter->close_section(); // ListAttachedRolePoliciesResult
  s->formatter->open_object_section("ResponseMetadata");
  s->formatter->dump_string("RequestId", s->trans_id);
  s->formatter->close_section(); // ResponseMetadata
  s->formatter->close_section(); // ListAttachedRolePoliciesResponse
}

// IAM 动作表把请求体传给附加操作，由请求框架接管新对象。
RGWOp* make_iam_attach_role_policy_op(const ceph::bufferlist& post_body) {
  return new RGWAttachRolePolicy_IAM(post_body);
}

// 创建持有转发表单的解除关联操作。
RGWOp* make_iam_detach_role_policy_op(const ceph::bufferlist& post_body) {
  return new RGWDetachRolePolicy_IAM(post_body);
}

// 列表只读已加载的角色，无需保留动作表传入的请求体。
RGWOp* make_iam_list_attached_role_policies_op(const ceph::bufferlist& unused) {
  return new RGWListAttachedRolePolicies_IAM();
}
