// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright contributors to the Ceph project
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include "rgw_rest_iam_user.h"

#include <utility>
#include "include/buffer.h"
#include "common/errno.h"
#include "rgw_arn.h"
#include "rgw_common.h"
#include "rgw_iam_managed_policy.h"
#include "rgw_op.h"
#include "rgw_process_env.h"
#include "rgw_rest.h"
#include "rgw_rest_iam.h"


// 为权限检查拼出用户资源名，避免把内部用户编号当成策略中的用户名。
static std::string make_resource_name(const RGWUserInfo& info)
{
  // 借用记录中的路径，默认值只用于此次拼接。
  std::string_view path = info.path;
  // 旧记录未存路径时补根目录，保证类型和名称之间有斜杠。
  if (path.empty()) {
    path = "/";
  }
  // 路径末尾已有分隔符，直接追加显示名。
  return string_cat_reserve(path, info.display_name);
}

// 创建、查询、更新和枚举用户共用这组 IAM 输出字段。
static void dump_iam_user(const RGWUserInfo& info, Formatter* f)
{
  // 路径按记录原值输出，用户名和内部标识分开编码。
  encode_json("Path", info.path, f);
  encode_json("UserName", info.display_name, f);
  encode_json("UserId", info.user_id, f);
  // 响应 ARN 由公共函数生成，根用户有专门的表示。
  encode_json("Arn", iam_user_arn(info), f);
  encode_json("CreateDate", info.create_date, f);
}


// CreateUser
// 以认证身份的账户为范围，创建用户并向调用者返回最终标识。
class RGWCreateUser_IAM : public RGWOp {
  // 保留分派时收到的表单，非主区转发不必重建参数。
  bufferlist post_body;
  // 初始化填入归属和名称，执行阶段再补用户编号与时间。
  RGWUserInfo info;

  // 转发成功后用主区结果覆盖调用方传入的编号。
  int forward_to_master(optional_yield y, const rgw::SiteConfig& site, std::string& uid);
 public:
  // 工厂构造操作时只保存请求体，认证后再确定归属。
  explicit RGWCreateUser_IAM(const ceph::bufferlist& post_body)
    : post_body(post_body) {}

  // 在权限检查前确定账户、路径和合法用户名。
  int init_processing(optional_yield y) override;
  // 按尚未写入的新用户资源检查创建动作。
  int verify_permission(optional_yield y) override;
  // 检查用户数量并在需要时取得主区分配的编号。
  void execute(optional_yield y) override;
  // 只在创建成功时序列化用户信息。
  void send_response() override;

  // 为请求框架提供创建用户的操作名。
  const char* name() const override { return "create_user"; }
  // 标记本次请求的用户创建类型。
  RGWOpType get_type() override { return RGW_OP_CREATE_USER; }
};

// 从已认证身份与解析后的 POST 参数构造新用户的授权目标。
int RGWCreateUser_IAM::init_processing(optional_yield y)
{
  // use account id from authenticated user/role. with AssumeRole, this may not
  // match the account of s->user
  // 角色会话按当前身份所属账户创建用户。
  if (const auto& account = s->auth.identity->get_account(); account) {
    info.account_id = account->id;
  } else {
    // 没有账户时不支持此操作，不回退到租户名。
    return -ERR_METHOD_NOT_ALLOWED;
  }

  // 读取可选的 IAM 路径，缺省或空值都落在根目录。
  info.path = s->info.args.get("Path");
  if (info.path.empty()) {
    info.path = "/";
  } else if (!validate_iam_path(info.path, s->err.message)) {
    // 显式路径格式错误时，校验函数已在请求中留下具体原因。
    return -EINVAL;
  }

  // IAM 用户名存入显示名字段，内部编号在执行阶段生成。
  info.display_name = s->info.args.get("UserName");
  // 拒绝空名、超过六十四字节或包含非法字符的名称。
  if (!validate_iam_user_name(info.display_name, s->err.message)) {
    return -EINVAL;
  }

  // TODO: Tags
  return 0;
}

// 对拟创建的完整路径求值，此时还没有可加载的用户对象。
int RGWCreateUser_IAM::verify_permission(optional_yield y)
{
  // 将路径和名称合成策略匹配的资源部分。
  const std::string resource_name = make_resource_name(info);
  // 路径自带斜杠，构造 ARN 时禁止再插入分隔符。
  const rgw::ARN arn{resource_name, "user", info.account_id, true};
  // 强制策略检查，未获允许时不会转入用户 ACL 检查。
  if (verify_user_permission(this, s, arn, rgw::IAM::iamCreateUser, true)) {
    return 0;
  }
  // 将权限错误交回公共请求流程，由其判断管理员例外。
  return -EACCES;
}

// 从主区成功响应逐层提取用户编号，缺少必需节点时停止本地创建。
int RGWCreateUser_IAM::forward_to_master(optional_yield y,
                                         const rgw::SiteConfig& site,
                                         std::string& uid)
{
  RGWXMLDecoder::XMLParser parser;
  // 解析器初始化失败时尚未转发请求。
  if (!parser.init()) {
    ldpp_dout(this, 0) << "ERROR: failed to initialize xml parser" << dendl;
    return -EINVAL;
  }

  // 原始表单仍携带这些字段，从请求参数表移除以免重复传递。
  s->info.args.remove("UserName");
  s->info.args.remove("Path");
  s->info.args.remove("PermissionsBoundary");
  s->info.args.remove("Action");
  s->info.args.remove("Version");
  // 标签参数另按有序表的键范围处理。
  auto& params = s->info.args.get_params();
  // 下界可能已指向带数字后缀的键，并不表示精确命中。
  if (auto lower = params.lower_bound("Tags.member."); lower != params.end()) {
    // 上下界使用同一个完整键，只会移除等值项，带编号的成员仍保留。
    auto upper = params.upper_bound("Tags.member.");
    params.erase(lower, upper);
  }

  // 使用请求用户信息和原始正文转发，错误详情可回填到当前请求。
  int r = forward_iam_request_to_master(this, site, s->user->get_info(),
                                        post_body, parser, s->info, s->err, y);
  // 转发返回负值时不再尝试解码成功正文。
  if (r < 0) {
    ldpp_dout(this, 20) << "ERROR: forward_iam_request_to_master failed with error code: " << r << dendl;
    return r;
  }

  // 在主区响应中查找创建用户的外层节点。
  XMLObj* response = parser.find_first("CreateUserResponse");;
  // 缺少外层时不能确认返回的是预期操作结果。
  if (!response) {
    ldpp_dout(this, 5) << "ERROR: unexpected xml: CreateUserResponse" << dendl;
    return -EINVAL;
  }

  // 继续限定在创建结果内查找，排除响应元数据。
  XMLObj* result = response->find_first("CreateUserResult");
  // 无结果节点时不能沿用本地随机编号。
  if (!result) {
    ldpp_dout(this, 5) << "ERROR: unexpected xml: CreateUserResult" << dendl;
    return -EINVAL;
  }

  // 在结果中定位承载用户字段的子节点。
  XMLObj* user = result->find_first("User");
  // 缺少用户对象时立即报告响应格式错误。
  if (!user) {
    ldpp_dout(this, 5) << "ERROR: unexpected xml: User" << dendl;
    return -EINVAL;
  }

  try {
    // 最后一个参数要求必须解出用户编号，直接写回输出引用。
    RGWXMLDecoder::decode_xml("UserId", uid, user, true);
  // 解码异常转成参数错误，主区可能已经完成创建。
  } catch (RGWXMLDecoder::err& err) {
    ldpp_dout(this, 5) << "ERROR: unexpected xml: UserId" << dendl;
    return -EINVAL;
  }

  ldpp_dout(this, 4) << "user_id decoded from forwarded response is " << uid << dendl;
  return 0;
}

// 先检查账户限额，再决定最终用户编号并提交本地创建。
void RGWCreateUser_IAM::execute(optional_yield y)
{
  // check the current user count against account limit
  RGWAccountInfo account;
  rgw::sal::Attrs attrs; // unused
  RGWObjVersionTracker objv; // unused
  // 从存储重新读取账户配置，此处只使用用户数上限。
  op_ret = driver->load_account_by_id(this, y, info.account_id,
                                      account, attrs, objv);
  // 读取失败时无法判定限额，保留驱动错误并停止。
  if (op_ret < 0) {
    ldpp_dout(this, 4) << "failed to load iam account "
        << info.account_id << ": " << cpp_strerror(op_ret) << dendl;
    return;
  }

  // 负数跳过计数，零表示连首个用户也不能创建。
  if (account.max_users >= 0) { // max_users < 0 means unlimited
    uint32_t count = 0;
    // 获取当前账户用户数，计数与后面的创建是分开的调用。
    op_ret = driver->count_account_users(this, y, info.account_id, count);
    // 计数失败不能按初始值零继续。
    if (op_ret < 0) {
      ldpp_dout(this, 4) << "failed to count users for iam account "
          << info.account_id << ": " << cpp_strerror(op_ret) << dendl;
      return;
    }
    // 现有数量已达上限时直接返回限额错误，不发起转发。
    if (std::cmp_greater_equal(count, account.max_users)) {
      s->err.message = fmt::format("User limit {} exceeded",
                                   account.max_users);
      op_ret = ERR_LIMIT_EXCEEDED;
      return;
    }
  }

  // generate user id. forward_to_master() may overwrite this
  uuid_d uuid;
  // 生成候选编号，主区本地创建时直接使用。
  uuid.generate_random();
  info.user_id.id = uuid.to_string();
  // 用户标识的租户部分来自认证身份，与账户字段分别保存。
  info.user_id.tenant = s->auth.identity->get_tenant();

  // 本地创建时间在转发前确定，转发只覆盖编号。
  info.create_date = ceph::real_clock::now();

  const rgw::SiteConfig& site = *s->penv.site;
  // 非元数据主区需要复用主区生成的用户编号。
  if (!site.is_meta_master()) {
    // 只传入标识中的编号部分供主区响应改写。
    op_ret = forward_to_master(y, site, info.user_id.id);
    // 转发或解码失败时跳过本地存储。
    if (op_ret) {
      return;
    }
  }

  // 确定最终编号后才向驱动取得对应的用户句柄。
  std::unique_ptr<rgw::sal::User> user = driver->get_user(info.user_id);
  // 将此前准备的完整记录放入新句柄。
  user->get_info() = info;

  // 排他写入且不提供旧记录，防止覆盖同一标识下的已有用户。
  constexpr bool exclusive = true;
  // 本地写入结果交给回包阶段，此处没有撤销主区创建的步骤。
  op_ret = user->store_user(this, y, exclusive, nullptr);
}

// 以本地执行结果决定是否附带用户对象。
void RGWCreateUser_IAM::send_response()
{
  // 成功才生成创建结果，失败交给公共错误编码。
  if (!op_ret) {
    dump_start(s); // <?xml block ?>
    Formatter* f = s->formatter;
    Formatter::ObjectSection response{*f, "CreateUserResponse", RGW_REST_IAM_XMLNS};
    {
      Formatter::ObjectSection result{*f, "CreateUserResult"};
      Formatter::ObjectSection user{*f, "User"};
      // 输出最终用户编号，转发方会从此节点读取它。
      dump_iam_user(info, f);
      // /User
      // /CreateUserResult
    }
    // 结果作用域结束后，将请求标识写到同级元数据节点。
    Formatter::ObjectSection metadata{*f, "ResponseMetadata"};
    f->dump_string("RequestId", s->trans_id);
    // /ResponseMetadata
    // /CreateUserResponse
  }

  // 先将创建结果映射到请求状态，供状态行和错误正文共用。
  set_req_state_err(s, op_ret);
  // 输出映射后的 HTTP 状态。
  dump_errno(s);
  // 失败时在此生成错误正文，成功时刷出上面准备的创建结果。
  end_header(s, this);
}


// GetUser
// 查询操作在鉴权前取得用户快照，执行阶段无需再次读取。
class RGWGetUser_IAM : public RGWOp {
  // 认证账户既约束按名查询，也用于构造授权 ARN。
  rgw_account_id account_id;
  // 独占持有请求用户的副本或驱动返回的目标，直到响应完成。
  std::unique_ptr<rgw::sal::User> user;
 public:
  // 省略用户名时选择请求用户，指定名称时限定账户查找。
  int init_processing(optional_yield y) override;
  // 对解析得到的用户检查读取权限。
  int verify_permission(optional_yield y) override;
  // 查询数据已准备好，保留框架要求的执行入口。
  void execute(optional_yield y) override;
  // 将授权通过的用户信息写入查询结果。
  void send_response() override;

  // 暴露用户单项查询名称。
  const char* name() const override { return "get_user"; }
  // 将此请求分类为读取用户。
  RGWOpType get_type() override { return RGW_OP_GET_USER; }
};

// 区分签名用户自查与账户内按名查询。
int RGWGetUser_IAM::init_processing(optional_yield y)
{
  // use account id from authenticated user/role. with AssumeRole, this may not
  // match the account of s->user
  // 从当前身份取得查询范围，不能假定角色与请求用户同账户。
  if (const auto& account = s->auth.identity->get_account(); account) {
    account_id = account->id;
  } else {
    // 无账户时即使未指定用户名也不能走自查路径。
    return -ERR_METHOD_NOT_ALLOWED;
  }

  const std::string username = s->info.args.get("UserName");
  // 名称为空时跳过按名查找和根用户过滤。
  if (username.empty()) {
    // If you do not specify a user name, IAM determines the user name
    // implicitly based on the AWS access key ID signing the request.
    // This operation works for access keys under the AWS account.
    // Consequently, you can use this operation to manage AWS account
    // root user credentials.
    // 克隆当前请求用户，后续回包使用独立句柄。
    user = s->user->clone();
    return 0;
  }

  // look up user by UserName
  // 按名查询还需携带认证身份的租户。
  const std::string& tenant = s->auth.identity->get_tenant();
  // 由驱动在账户内解析名称并填充目标句柄。
  int r = driver->load_account_user_by_name(this, y, account_id,
                                            tenant, username, &user);
  // root user is hidden from user apis
  // 加载失败时句柄可能为空，先判空再读取类型。
  const bool is_root = (user && user->get_type() == TYPE_ROOT);
  // 具名根用户与查无此人使用同一协议错误。
  if (r == -ENOENT || is_root) {
    s->err.message = "No such UserName in the account";
    return -ERR_NO_SUCH_ENTITY;
  }
  // 其他存储错误原样返回，阻止后续解引用无效句柄。
  return r;
}

// 自查和具名查询都要经过同一读取权限检查。
int RGWGetUser_IAM::verify_permission(optional_yield y)
{
  // 使用已选用户的实际路径和显示名构造资源。
  const RGWUserInfo& info = user->get_info();
  const std::string resource_name = make_resource_name(info);
  const rgw::ARN arn{resource_name, "user", account_id, true};
  // 对认证账户下的资源检查读取动作，未允许则返回访问拒绝。
  if (verify_user_permission(this, s, arn, rgw::IAM::iamGetUser, true)) {
    return 0;
  }
  return -EACCES;
}

// 查找已在初始化阶段完成，鉴权后直接进入回包。
void RGWGetUser_IAM::execute(optional_yield y)
{
}

// 将此前加载的用户按 IAM 单项查询结构返回。
void RGWGetUser_IAM::send_response()
{
  // 错误路径跳过成功结果，避免输出用户字段。
  if (!op_ret) {
    dump_start(s); // <?xml block ?>
    Formatter* f = s->formatter;
    Formatter::ObjectSection response{*f, "GetUserResponse", RGW_REST_IAM_XMLNS};
    {
      Formatter::ObjectSection result{*f, "GetUserResult"};
      Formatter::ObjectSection User{*f, "User"};
      // 使用鉴权时的快照，不在发送阶段重新查名。
      dump_iam_user(user->get_info(), f);
      // /User
      // /GetUserResult
    }
    // 请求标识与查询结果并列返回。
    Formatter::ObjectSection metadata{*f, "ResponseMetadata"};
    f->dump_string("RequestId", s->trans_id);
    // /ResponseMetadata
    // /GetUserResponse
  }

  // 映射操作结果后交由通用 HTTP 响应路径收尾。
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this);
}


// UpdateUser
// 在同一次用户更新中应用可选的路径和名称变更。
class RGWUpdateUser_IAM : public RGWOp {
  // 保存包含原名和新值的请求体，供主区重放。
  bufferlist post_body;
  // 空路径表示不修改原路径。
  std::string new_path;
  // 非空新名称替换显示名，用户内部编号保持不变。
  std::string new_username;
  // 保存按原名加载的用户，版本冲突后在此句柄上重新加载。
  std::unique_ptr<rgw::sal::User> user;

  // 只要求主区转发成功，本地变更仍取自已解析参数。
  int forward_to_master(optional_yield y, const rgw::SiteConfig& site);
 public:
  // 构造时保留表单，稍后结合认证身份选择目标。
  explicit RGWUpdateUser_IAM(const ceph::bufferlist& post_body)
    : post_body(post_body) {}

  // 校验新字段并按旧名加载用户。
  int init_processing(optional_yield y) override;
  // 使用修改前的用户资源检查权限。
  int verify_permission(optional_yield y) override;
  // 转发通过后在最新读取的记录上应用修改。
  void execute(optional_yield y) override;
  // 成功时返回更新后的用户字段。
  void send_response() override;

  // 供请求框架识别更新用户名或路径的操作。
  const char* name() const override { return "update_user"; }
  // 将用户更新与密钥更新分开分类。
  RGWOpType get_type() override { return RGW_OP_UPDATE_USER; }
};

// 在加载旧记录前验证可选变更，保留缺省字段的原值。
int RGWUpdateUser_IAM::init_processing(optional_yield y)
{
  // use account id from authenticated user/role. with AssumeRole, this may not
  // match the account of s->user
  rgw_account_id account_id;
  // 选择认证身份的账户作为旧用户名的查找范围。
  if (const auto& account = s->auth.identity->get_account(); account) {
    account_id = account->id;
  } else {
    // 无账户时拒绝更新，不以租户代替账户。
    return -ERR_METHOD_NOT_ALLOWED;
  }

  // 读取新路径，只有非空时才执行路径校验。
  new_path = s->info.args.get("NewPath");
  if (!new_path.empty() && !validate_iam_path(new_path, s->err.message)) {
    return -EINVAL;
  }

  // 新用户名可省略，提供时须符合创建用户的命名规则。
  new_username = s->info.args.get("NewUserName");
  if (!new_username.empty() &&
      !validate_iam_user_name(new_username, s->err.message)) {
    return -EINVAL;
  }

  // 原名用于定位目标，即使只改路径也必须提供。
  const std::string username = s->info.args.get("UserName");
  // 原名为空时不能推断为修改当前请求用户。
  if (username.empty()) {
    s->err.message = "Missing required element UserName";
    return -EINVAL;
  }

  // look up user by UserName
  const std::string& tenant = s->auth.identity->get_tenant();
  // 使用认证租户和账户按原名取得可写用户句柄。
  int r = driver->load_account_user_by_name(this, y, account_id,
                                            tenant, username, &user);
  // root user is hidden from user apis
  // 仅对成功取得的句柄读取根用户类型。
  const bool is_root = (user && user->get_type() == TYPE_ROOT);
  // 对具名根用户隐藏其存在，其他加载错误由下方透传。
  if (r == -ENOENT || is_root) {
    s->err.message = "No such UserName in the account";
    return -ERR_NO_SUCH_ENTITY;
  }
  return r;
}

// 鉴权针对现有用户，尚未把新路径或新名称写入记录。
int RGWUpdateUser_IAM::verify_permission(optional_yield y)
{
  const RGWUserInfo& info = user->get_info();
  // 从旧记录生成资源名，账户也取自该记录。
  const std::string resource_name = make_resource_name(info);
  const rgw::ARN arn{resource_name, "user", info.account_id, true};
  // 只有策略允许更新该资源时才从这里返回成功。
  if (verify_user_permission(this, s, arn, rgw::IAM::iamUpdateUser, true)) {
    return 0;
  }
  return -EACCES;
}

// 把改名或路径变更交给主区，调用方不消费成功正文中的用户字段。
int RGWUpdateUser_IAM::forward_to_master(optional_yield y, const rgw::SiteConfig& site)
{
  RGWXMLDecoder::XMLParser parser;
  // 无法初始化响应解析器时终止转发。
  if (!parser.init()) {
    ldpp_dout(this, 0) << "ERROR: failed to initialize xml parser" << dendl;
    return -EINVAL;
  }

  // 从参数表去掉表单已携带的变更字段、原名和协议参数。
  s->info.args.remove("NewPath");
  s->info.args.remove("NewUserName");
  s->info.args.remove("UserName");
  s->info.args.remove("Action");
  s->info.args.remove("Version");

  // 转发原始正文并沿用请求错误对象接收主区错误。
  int r = forward_iam_request_to_master(this, site, s->user->get_info(),
                                        post_body, parser, s->info, s->err, y);
  // 主区失败时向执行阶段传回原错误，禁止继续本地更新。
  if (r < 0) {
    ldpp_dout(this, 20) << "ERROR: forward_iam_request_to_master failed with error code: " << r << dendl;
    return r;
  }
  return 0;
}

// 把远端转发放在本地冲突重试之外，避免每次重读都再次发送。
void RGWUpdateUser_IAM::execute(optional_yield y)
{
  const rgw::SiteConfig& site = *s->penv.site;
  // 元数据主区跳过转发，其他区先取得转发结果。
  if (!site.is_meta_master()) {
    op_ret = forward_to_master(y, site);
    // 转发未成功时不修改当前句柄。
    if (op_ret) {
      return;
    }
  }

  // 遇到版本冲突会清除旧版本并重载，最多重试十轮，仍冲突则返回并发修改错误。
  op_ret = retry_raced_user_write(this, y, user.get(),
      [this, y] {
        // 每轮都从当前句柄取值，避免沿用冲突前的快照。
        RGWUserInfo& info = user->get_info();
        // 保存本轮修改前的用户信息，供比较和更新索引使用。
        RGWUserInfo old_info = info;

        // 只有指定新路径时才覆盖当前路径。
        if (!new_path.empty()) {
          info.path = new_path;
        }
        // 改名独立于路径变更，两者可同时生效。
        if (!new_username.empty()) {
          info.display_name = new_username;
        }

        // 两项均与本轮旧值相同时直接成功，避免无效写入。
        if (info.path == old_info.path &&
            info.display_name == old_info.display_name) {
          return 0; // no changes to write
        }

        // 非排他更新将旧记录与新状态一并交给驱动。
        constexpr bool exclusive = false;
        return user->store_user(this, y, exclusive, &old_info);
      });
}

// 成功响应反映最终一轮用户状态，包括无需写入的情况。
void RGWUpdateUser_IAM::send_response()
{
  // 只有更新成功才构造用户结果节点。
  if (!op_ret) {
    dump_start(s); // <?xml block ?>
    Formatter* f = s->formatter;
    Formatter::ObjectSection response{*f, "UpdateUserResponse", RGW_REST_IAM_XMLNS};
    {
      Formatter::ObjectSection result{*f, "UpdateUserResult"};
      Formatter::ObjectSection User{*f, "User"};
      // 读取当前句柄，确保输出使用新名称及路径。
      dump_iam_user(user->get_info(), f);
      // /User
      // /UpdateUserResult
    }
    // 将事务标识放在结果之外以便关联该次更新。
    Formatter::ObjectSection metadata{*f, "ResponseMetadata"};
    f->dump_string("RequestId", s->trans_id);
    // /ResponseMetadata
    // /UpdateUserResponse
  }

  // 失败时也需由公共路径输出状态与错误正文。
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this);
}


// DeleteUser
// 删除具名用户，由元数据主区裁定是否仍有阻止删除的资源。
class RGWDeleteUser_IAM : public RGWOp {
  // 非主区保留原始删除表单供转发。
  bufferlist post_body;
  // 持有通过名称查出的用户及其策略属性。
  std::unique_ptr<rgw::sal::User> user;

  // 由主区执行删除，返回值决定是否继续清理本地记录。
  int forward_to_master(optional_yield y, const rgw::SiteConfig& site);
  // 检查访问密钥、内联策略和托管策略绑定是否清空。
  int check_empty();
 public:
  // 暂存表单，目标在认证完成后解析。
  explicit RGWDeleteUser_IAM(const ceph::bufferlist& post_body)
    : post_body(post_body) {}

  // 要求明确指定当前账户中的非根用户。
  int init_processing(optional_yield y) override;
  // 在删除前核对目标 ARN 的删除权限。
  int verify_permission(optional_yield y) override;
  // 区分主区检查和非主区转发，再删除本区记录。
  void execute(optional_yield y) override;
  // 成功只回请求元数据，冲突时返回具体阻塞原因。
  void send_response() override;

  // 提供用户删除操作名称。
  const char* name() const override { return "delete_user"; }
  // 将删除用户记录标记为独立请求类型。
  RGWOpType get_type() override { return RGW_OP_DELETE_USER; }
};

// 先按认证账户解析待删除用户，初始化失败不会进入转发。
int RGWDeleteUser_IAM::init_processing(optional_yield y)
{
  // use account id from authenticated user/role. with AssumeRole, this may not
  // match the account of s->user
  rgw_account_id account_id;
  // 使用角色或用户身份上的账户编号定位目标。
  if (const auto& account = s->auth.identity->get_account(); account) {
    account_id = account->id;
  } else {
    // 当前身份没有账户时不提供删除用户功能。
    return -ERR_METHOD_NOT_ALLOWED;
  }

  // 读取要删除的用户名，不允许省略后默认指向本人。
  const std::string username = s->info.args.get("UserName");
  // 缺失名称时给提前回包路径留下明确错误。
  if (username.empty()) {
    s->err.message = "Missing required element UserName";
    return -EINVAL;
  }

  // look up user by UserName
  const std::string& tenant = s->auth.identity->get_tenant();
  // 通过账户、租户和用户名加载目标及后续检查需要的属性。
  int r = driver->load_account_user_by_name(this, y, account_id,
                                            tenant, username, &user);
  // root user is hidden from user apis
  // 空句柄不读取类型，防止查找失败后解引用。
  const bool is_root = (user && user->get_type() == TYPE_ROOT);
  // 根用户与不存在的名称统一报告实体不存在。
  if (r == -ENOENT || is_root) {
    s->err.message = "No such UserName in the account";
    return -ERR_NO_SUCH_ENTITY;
  }
  // 其余读取错误由请求框架提前处理。
  return r;
}

// 用已加载记录的账户和完整路径校验删除权限。
int RGWDeleteUser_IAM::verify_permission(optional_yield y)
{
  const RGWUserInfo& info = user->get_info();
  // 由目标的路径和显示名得到策略资源名。
  const std::string resource_name = make_resource_name(info);
  const rgw::ARN arn{resource_name, "user", info.account_id, true};
  // 删除动作需获得策略许可，否则返回权限错误。
  if (verify_user_permission(this, s, arn, rgw::IAM::iamDeleteUser, true)) {
    return 0;
  }
  return -EACCES;
}

// 转发删除请求，主区负责判断用户是否仍有关联资源。
int RGWDeleteUser_IAM::forward_to_master(optional_yield y, const rgw::SiteConfig& site)
{
  RGWXMLDecoder::XMLParser parser;
  // 无法准备 XML 解析器时不向主区发请求。
  if (!parser.init()) {
    ldpp_dout(this, 0) << "ERROR: failed to initialize xml parser" << dendl;
    return -EINVAL;
  }

  // 删除表单已包含目标名和协议参数，避免同时作为查询参数发送。
  s->info.args.remove("UserName");
  s->info.args.remove("Action");
  s->info.args.remove("Version");

  // 用原始表单调用主区并把错误信息保留在请求上下文。
  int r = forward_iam_request_to_master(this, site, s->user->get_info(),
                                        post_body, parser, s->info, s->err, y);
  // 失败直接回传，调用方不会尝试本地删除。
  if (r < 0) {
    ldpp_dout(this, 20) << "ERROR: forward_iam_request_to_master failed with error code: " << r << dendl;
    return r;
  }
  return 0;
}

// 对用户当前快照检查三类删除冲突，不主动移除关联资源。
int RGWDeleteUser_IAM::check_empty()
{
  // 非主区不根据可能滞后的本地记录否决主区的决定。
  if (!s->penv.site->is_meta_master()) {
    // only check on the master zone. if a forwarded DeleteUser request
    // succeeds on the master zone, it needs to succeed here too
    return 0;
  }

  // verify that all user resources are removed first
  // 先检查用户记录直接维护的密钥集合。
  const RGWUserInfo& info = user->get_info();
  // 即使密钥已停用，只要仍在集合里就会阻止删除。
  if (!info.access_keys.empty()) {
    s->err.message = "The user cannot be deleted until its AccessKeys are removed";
    return -ERR_DELETE_CONFLICT;
  }

  // 两类策略存放在用户属性中，缺少对应属性时跳过该项。
  const auto& attrs = user->get_attrs();
  // 属性存在还需解码，空策略表本身不会阻止删除。
  if (auto p = attrs.find(RGW_ATTR_USER_POLICY); p != attrs.end()) {
    std::map<std::string, std::string> policies;
    try {
      // 解出以策略名为键的内联策略表。
      decode(policies, p->second);
    // 属性损坏时无法确认策略为空，返回存储错误。
    } catch (const buffer::error&) {
      ldpp_dout(this, 0) << "ERROR: failed to decode user policies" << dendl;
      return -EIO;
    }

    // 任一内联策略仍在就要求先删除策略。
    if (!policies.empty()) {
      s->err.message = "The user cannot be deleted until all user policies are removed";
      return -ERR_DELETE_CONFLICT;
    }
  }
  // 独立检查托管策略绑定，不能用内联策略为空代替。
  if (auto p = attrs.find(RGW_ATTR_MANAGED_POLICY); p != attrs.end()) {
    rgw::IAM::ManagedPolicies policies;
    try {
      // 从属性还原托管策略的 ARN 集合。
      decode(policies, p->second);
    // 解码失败按读取异常退出，避免误判为未绑定。
    } catch (const buffer::error&) {
      ldpp_dout(this, 0) << "ERROR: failed to decode managed policies" << dendl;
      return -EIO;
    }

    // 仍有关联 ARN 时要求先解除绑定。
    if (!policies.arns.empty()) {
      s->err.message = "The user cannot be deleted until all managed policies are detached";
      return -ERR_DELETE_CONFLICT;
    }
  }

  // 所检查的资源均未阻止删除，允许继续调用驱动。
  return 0;
}

// 主区检查或转发通过后才执行本区删除。
void RGWDeleteUser_IAM::execute(optional_yield y)
{
  const rgw::SiteConfig& site = *s->penv.site;
  // 非主区先发送原始请求，主区本地则直接检查关联资源。
  if (!site.is_meta_master()) {
    op_ret = forward_to_master(y, site);
  } else {
    // 主区根据初始化时取得的用户和属性判断是否冲突。
    op_ret = check_empty();
  }
  // 转发失败、资源冲突或策略解码错误都会阻止本地删除。
  if (op_ret) {
    return;
  }

  // 清理已定位的用户，结果可能与初始化时的存在性不同。
  op_ret = user->remove_user(this, y);

  // 仅对执行删除时发现的记录缺失作分区处理。
  if (op_ret == -ENOENT) {
    // 非主区此前已通过转发，目标已不存在也视为达到预期。
    if (!site.is_meta_master()) {
      // delete succeeded on the master, return that success here too
      op_ret = 0;
    } else {
      // 主区本地删除发现目标消失时仍报告实体不存在。
      s->err.message = "No such UserName in the account";
      op_ret = -ERR_NO_SUCH_ENTITY;
    }
  }
}

// 删除成功无需再读取已移除的用户对象。
void RGWDeleteUser_IAM::send_response()
{
  // 只在成功时生成带请求标识的响应。
  if (!op_ret) {
    dump_start(s); // <?xml block ?>
    Formatter* f = s->formatter;
    Formatter::ObjectSection response{*f, "DeleteUserResponse", RGW_REST_IAM_XMLNS};
    Formatter::ObjectSection metadata{*f, "ResponseMetadata"};
    f->dump_string("RequestId", s->trans_id);
    // /ResponseMetadata
    // /DeleteUserResponse
  }

  // 将删除冲突等执行结果映射到协议回包。
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this);
}


// ListUsers
// 按路径前缀枚举账户用户，以驱动返回的游标标记下一页。
class RGWListUsers_IAM : public RGWOp {
  // 账户编号约束列表权限和驱动枚举范围。
  rgw_account_id account_id;
  // 请求提供的起始游标，首次请求可为空。
  std::string marker;
  // 交给驱动筛选用户路径的前缀。
  std::string path_prefix;
  // 默认单页请求一百条用户记录。
  int max_items = 100;

  // 记录是否已经开始发送，避免完成阶段重复写响应头。
  bool started_response = false;
  // 选择错误回包或开启分块用户列表。
  void start_response();
  // 在数组之后补充截断标志与可选续页游标。
  void end_response(std::string_view next_marker);
  // 将本批可见用户写出，保留外层节点供收尾使用。
  void send_response_data(std::span<RGWUserInfo> users);
 public:
  // 从认证身份和表单读取列表边界。
  int init_processing(optional_yield y) override;
  // 列表动作针对账户内的用户资源整体求值。
  int verify_permission(optional_yield y) override;
  // 请求一页数据并在执行阶段发送。
  void execute(optional_yield y) override;
  // 仅在执行阶段未开始响应时补发状态。
  void send_response() override;

  // 标识账户用户列表操作。
  const char* name() const override { return "list_users"; }
  // 区分用户枚举与单项读取。
  RGWOpType get_type() override { return RGW_OP_LIST_USERS; }
};

// 确定账户和分页参数，实际路径筛选交给存储驱动。
int RGWListUsers_IAM::init_processing(optional_yield y)
{
  // use account id from authenticated user/role. with AssumeRole, this may not
  // match the account of s->user
  // 使用当前身份所属账户，角色会话也按这个范围列举。
  if (const auto& account = s->auth.identity->get_account(); account) {
    account_id = account->id;
  } else {
    // 无账户时不能枚举账户用户。
    return -ERR_METHOD_NOT_ALLOWED;
  }

  // 续页位置和路径过滤条件独立传给驱动。
  marker = s->info.args.get("Marker");
  path_prefix = s->info.args.get("PathPrefix");

  // 未提供页大小时保留字段默认值。
  int r = s->info.args.get_int("MaxItems", &max_items, max_items);
  // 拒绝解析错误和超过一千条的请求，此处没有另设正数下限。
  if (r < 0 || max_items > 1000) {
    s->err.message = "Invalid value for MaxItems";
    return -EINVAL;
  }

  return 0;
}

// 对账户级用户列表检查一次权限，不逐个匹配返回的用户。
int RGWListUsers_IAM::verify_permission(optional_yield y)
{
  // 空资源名配合已有路径标志，使 ARN 资源部分只有用户类型。
  const std::string resource_name = "";
  const rgw::ARN arn{resource_name, "user", account_id, true};
  // 路径前缀不参与这里的策略求值。
  if (verify_user_permission(this, s, arn, rgw::IAM::iamListUsers, true)) {
    return 0;
  }
  return -EACCES;
}

// 取得一页用户后直接输出数据和分页信息。
void RGWListUsers_IAM::execute(optional_yield y)
{
  // 租户维度与账户编号都来自认证身份。
  const std::string& tenant = s->auth.identity->get_tenant();

  rgw::sal::UserList listing;
  // 先用请求游标初始化续页字段，调用时也作为起点传入。
  listing.next_marker = marker;

  // 由驱动按前缀、起点和条数填充用户及下一页位置。
  op_ret = driver->list_account_users(this, y, account_id, tenant,
                                      path_prefix, listing.next_marker,
                                      max_items, listing);
  // 找不到列表时按成功继续，不额外重置游标。
  if (op_ret == -ENOENT) {
    op_ret = 0;
  } else if (op_ret < 0) {
    // 其他错误在写出响应头前退出，留给完成阶段处理。
    return;
  }

  // 即使结果为空，发送函数也会先开启列表响应。
  send_response_data(listing.users);

  // 兜底确保关闭列表前已打开外层节点。
  if (!started_response) {
    started_response = true;
    start_response();
  }
  // 用驱动留下的游标收尾，不按可见用户数推算下一页。
  end_response(listing.next_marker);
}

// 在首次输出时一次确定 HTTP 状态和传输方式。
void RGWListUsers_IAM::start_response()
{
  // 成功使用分块传输，错误路径不预设正文长度。
  const int64_t proposed_content_length =
      op_ret ? NO_CONTENT_LENGTH : CHUNKED_TRANSFER_ENCODING;

  // 将列表读取结果映射为协议状态并发送响应头。
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this, to_mime_type(s->format), proposed_content_length);

  // 错误路径到此为止，不再打开成功列表节点。
  if (op_ret) {
    return;
  }

  // 开始 XML 文档并保持用户数组打开以接收成员。
  dump_start(s); // <?xml block ?>
  s->formatter->open_object_section_in_ns("ListUsersResponse", RGW_REST_IAM_XMLNS);
  s->formatter->open_object_section("ListUsersResult");
  s->formatter->open_array_section("Users");
}

// 将分页字段写在用户数组之外并刷新剩余正文。
void RGWListUsers_IAM::end_response(std::string_view next_marker)
{
  s->formatter->close_section(); // Users

  // 仅以续页游标是否为空判断还有没有下一页。
  const bool truncated = !next_marker.empty();
  s->formatter->dump_bool("IsTruncated", truncated);
  // 未截断时省略游标字段。
  if (truncated) {
    s->formatter->dump_string("Marker", next_marker);
  }

  s->formatter->close_section(); // ListUsersResult
  s->formatter->close_section(); // ListUsersResponse
  // 最后一次刷新同时重置格式器，结束本页输出。
  rgw_flush_formatter_and_reset(s, s->formatter);
}

// 输出本批非根用户，不在批次之间关闭整个响应。
void RGWListUsers_IAM::send_response_data(std::span<RGWUserInfo> users)
{
  // 首次调用即标记已开始，空批次也需要合法的列表外层。
  if (!started_response) {
    started_response = true;
    start_response();
  }

  // 依次检查驱动返回的记录，过滤不会触发补读。
  for (const auto& info : users) {
    // 根用户不进入公开成员数组。
    if (info.type == TYPE_ROOT) {
      continue; // root user is hidden from user apis
    }
    s->formatter->open_object_section("member");
    // 普通用户使用与单项查询相同的字段格式。
    dump_iam_user(info, s->formatter);
    s->formatter->close_section(); // member
  }

  // flush after each chunk
  // 刷出当前批次，外层节点留给分页收尾。
  rgw_flush_formatter(s, s->formatter);
}

// 框架调用完成钩子时只处理尚未发出的响应。
void RGWListUsers_IAM::send_response()
{
  // 如果读取已提前失败，由这里发出错误头和错误正文。
  if (!started_response) { // errored out before execute() wrote anything
    start_response();
  }
}


// 创建和枚举共用的密钥摘要只含标识、状态及创建时间。
void dump_access_key(const RGWAccessKey& key, Formatter* f)
{
  encode_json("AccessKeyId", key.id, f);
  // 将内部启用位转换为协议规定的状态字符串。
  encode_json("Status", key.active ? "Active" : "Inactive", f);
  encode_json("CreateDate", key.create_date, f);
}

// CreateAccessKey
// 为指定用户或请求用户创建访问密钥，多区写入共用主区返回的凭据。
class RGWCreateAccessKey_IAM : public RGWOp {
  // 原始表单用于把创建动作交给主区。
  bufferlist post_body;
  // 保存密钥所属用户，写入冲突后重载该句柄。
  std::unique_ptr<rgw::sal::User> user;
  // 持有本次生成或从主区解出的凭据，跨本地重试复用。
  RGWAccessKey key;

  // 将主区响应的密钥字段写回调用者提供的凭据对象。
  int forward_to_master(optional_yield y, const rgw::SiteConfig& site,
                        RGWAccessKey& cred);
 public:
  // 分派时保存请求体，用户解析留到认证之后。
  explicit RGWCreateAccessKey_IAM(const ceph::bufferlist& post_body)
    : post_body(post_body) {}

  // 选择签名用户或验证显式指定的用户名。
  int init_processing(optional_yield y) override;
  // 按所属用户的资源检查创建密钥权限。
  int verify_permission(optional_yield y) override;
  // 读取账户限制并把凭据加入用户记录。
  void execute(optional_yield y) override;
  // 仅在成功创建时附上新凭据的秘密字段。
  void send_response() override;

  // 提供创建访问密钥的内部名称。
  const char* name() const override { return "create_access_key"; }
  // 将密钥创建与用户创建区分开。
  RGWOpType get_type() override { return RGW_OP_CREATE_ACCESS_KEY; }
};

// 为创建凭据确定目标用户，具名和省略名称时对根用户的处理不同。
int RGWCreateAccessKey_IAM::init_processing(optional_yield y)
{
  // use account id from authenticated user/role. with AssumeRole, this may not
  // match the account of s->user
  rgw_account_id account_id;
  // 先确认身份具有账户，再允许选择签名用户。
  if (const auto& account = s->auth.identity->get_account(); account) {
    account_id = account->id;
  } else {
    // 无账户上下文时不支持通过此接口创建密钥。
    return -ERR_METHOD_NOT_ALLOWED;
  }

  const std::string username = s->info.args.get("UserName");
  // 省略名称时使用当前请求用户，不经过具名查询的根用户过滤。
  if (username.empty()) {
    // If you do not specify a user name, IAM determines the user name
    // implicitly based on the AWS access key ID signing the request.
    // This operation works for access keys under the AWS account.
    // Consequently, you can use this operation to manage AWS account
    // root user credentials.
    // 克隆请求用户，使后续修改作用在独立的用户句柄上。
    user = s->user->clone();
    return 0;
  }
  // 显式名称先按 IAM 命名规则校验，失败不访问存储。
  if (!validate_iam_user_name(username, s->err.message)) {
    return -EINVAL;
  }

  // look up user by UserName
  const std::string& tenant = s->auth.identity->get_tenant();
  // 使用认证账户和租户查找凭据所属用户。
  int r = driver->load_account_user_by_name(this, y, account_id,
                                            tenant, username, &user);
  // root user is hidden from user apis
  // 在已取得句柄的情况下才检查根用户类型。
  const bool is_root = (user && user->get_type() == TYPE_ROOT);
  // 具名根用户和未找到目标都映射为实体不存在。
  if (r == -ENOENT || is_root) {
    s->err.message = "No such UserName in the account";
    return -ERR_NO_SUCH_ENTITY;
  }
  // 其他加载错误保留驱动返回码。
  return r;
}

// 创建密钥的授权目标是用户，此时尚未生成密钥标识。
int RGWCreateAccessKey_IAM::verify_permission(optional_yield y)
{
  const RGWUserInfo& info = user->get_info();
  // 用用户实际路径和显示名拼接策略资源。
  const std::string resource_name = make_resource_name(info);
  const rgw::ARN arn{resource_name, "user", info.account_id, true};
  // 要求策略允许对该用户执行创建密钥动作。
  if (verify_user_permission(this, s, arn, rgw::IAM::iamCreateAccessKey, true)) {
    return 0;
  }
  return -EACCES;
}

// 从主区响应还原凭据，避免各区分别保存不同的随机值。
int RGWCreateAccessKey_IAM::forward_to_master(optional_yield y,
                                              const rgw::SiteConfig& site,
                                              RGWAccessKey& cred)
{
  RGWXMLDecoder::XMLParser parser;
  // 解析器不可用时在发送前退出。
  if (!parser.init()) {
    ldpp_dout(this, 0) << "ERROR: failed to initialize xml parser" << dendl;
    return -EINVAL;
  }

  // 从参数表移除已经随表单发送的用户名及协议字段。
  s->info.args.remove("UserName");
  s->info.args.remove("Action");
  s->info.args.remove("Version");

  // 转发原始创建请求，复用请求状态接收主区错误。
  int r = forward_iam_request_to_master(this, site, s->user->get_info(),
                                        post_body, parser, s->info, s->err, y);
  // 转发失败时不能继续使用先前生成的本地候选凭据。
  if (r < 0) {
    ldpp_dout(this, 20) << "ERROR: forward_iam_request_to_master failed with error code: " << r << dendl;
    return r;
  }

  // 先定位创建密钥的响应外层。
  XMLObj* response = parser.find_first("CreateAccessKeyResponse");;
  // 外层缺失时无法进入创建结果，按格式错误返回。
  if (!response) {
    ldpp_dout(this, 5) << "ERROR: unexpected xml: CreateAccessKeyResponse" << dendl;
    return -EINVAL;
  }

  // 在响应内查找承载凭据的结果节点。
  XMLObj* result = response->find_first("CreateAccessKeyResult");
  // 缺少结果时终止，本地用户尚未写入新凭据。
  if (!result) {
    ldpp_dout(this, 5) << "ERROR: unexpected xml: CreateAccessKeyResult" << dendl;
    return -EINVAL;
  }

  // 从结果中取得密钥子节点，后续解码依赖此指针。
  XMLObj* access_key = result->find_first("AccessKey");
  // 此处实际检查的是用户句柄，未检查上行取得的密钥节点。
  if (!user) {
    ldpp_dout(this, 5) << "ERROR: unexpected xml: AccessKey" << dendl;
    return -EINVAL;
  }

  try {
    // 主区的标识和秘密值都是必填字段，分别覆盖本地候选值。
    RGWXMLDecoder::decode_xml("AccessKeyId", cred.id, access_key, true);
    RGWXMLDecoder::decode_xml("SecretAccessKey", cred.key, access_key, true);
    // 创建日期按可选字段解码。
    RGWXMLDecoder::decode_xml("CreateDate", cred.create_date, access_key);
  // 将解码器抛出的字段错误映射为参数错误。
  } catch (RGWXMLDecoder::err& err) {
    ldpp_dout(this, 5) << "ERROR: unexpected xml: AccessKey" << dendl;
    return -EINVAL;
  }

  return 0;
}

// 在重试范围外准备凭据，在每轮本地修改中按用户重新计算数量。
void RGWCreateAccessKey_IAM::execute(optional_yield y)
{
  // 未设置上限与明确限制为零需要分别表示。
  std::optional<int> max_keys;
  {
    // read account's access key limit
    RGWAccountInfo account;
    rgw::sal::Attrs attrs; // unused
    RGWObjVersionTracker objv; // unused
    // 根据目标用户所属账户读取每个用户可持有的密钥上限。
    op_ret = driver->load_account_by_id(this, y, user->get_info().account_id,
                                        account, attrs, objv);
    // 账户配置不可读时不能继续生成密钥。
    if (op_ret < 0) {
      ldpp_dout(this, 4) << "failed to load iam account "
          << user->get_info().account_id << ": " << cpp_strerror(op_ret) << dendl;
      return;
    }
    // 负值保持无限制，零也要保存为有效上限。
    if (account.max_access_keys >= 0) { // max < 0 means unlimited
      max_keys = account.max_access_keys;
    }
  }

  // generate the key. forward_to_master() may overwrite this
  // 生成候选访问标识失败时返回内部错误，不再生成配对秘密值。
  if (rgw_generate_access_key(this, y, driver, key.id) < 0) {
    s->err.message = "failed to generate s3 access key";
    op_ret = -ERR_INTERNAL_ERROR;
    return;
  }
  // 为候选标识配套生成秘密值并记录本地创建时间。
  rgw_generate_secret_key(get_cct(), key.key);
  key.create_date = ceph::real_clock::now();

  const rgw::SiteConfig& site = *s->penv.site;
  // 非主区在尝试本地写入前先取得主区实际创建的凭据。
  if (!site.is_meta_master()) {
    op_ret = forward_to_master(y, site, key);
    // 主区拒绝或响应解码失败时停止，避免写入本地候选值。
    if (op_ret) {
      return;
    }
  }

  // 版本冲突时仅重载用户并重做插入和计数，不重复生成或转发。
  op_ret = retry_raced_user_write(this, y, user.get(),
      [this, y, &max_keys] {
        RGWUserInfo& info = user->get_info();
        // 留存本轮修改前的用户信息，供驱动识别密钥变化。
        RGWUserInfo old_info = info;

        // 按标识写入映射，同一标识再次出现不会增加条数。
        info.access_keys[key.id] = key;

        // check the current count against account limit
        // 在插入后的集合上判断是否超限，等于上限仍允许写入。
        if (max_keys && std::cmp_greater(info.access_keys.size(), *max_keys)) {
          s->err.message = fmt::format("Access key limit {} exceeded", *max_keys);
          // 超限时只改了当前内存副本，不向驱动提交本轮更改。
          return -ERR_LIMIT_EXCEEDED;
        }

        constexpr bool exclusive = false;
        // 非排他更新既有用户，冲突返回给外层重试逻辑。
        return user->store_user(this, y, exclusive, &old_info);
      });
}

// 生成创建响应，秘密值只在成功分支写入结果。
void RGWCreateAccessKey_IAM::send_response()
{
  // 生成或存储失败时不输出任何候选凭据。
  if (!op_ret) {
    dump_start(s); // <?xml block ?>
    Formatter* f = s->formatter;
    Formatter::ObjectSection response{*f, "CreateAccessKeyResponse", RGW_REST_IAM_XMLNS};
    {
      Formatter::ObjectSection result{*f, "CreateAccessKeyResult"};
      Formatter::ObjectSection accesskey{*f, "AccessKey"};
      // 标明实际所属用户，并输出可供后续列表查询的摘要。
      encode_json("UserName", user->get_display_name(), f);
      dump_access_key(key, f);
      // 创建响应在摘要之外单独返回秘密值，列表不会调用这一步。
      encode_json("SecretAccessKey", key.key, f);
      // /AccessKey
      // /CreateAccessKeyResult
    }
    // 关闭凭据结果后再写入请求标识。
    Formatter::ObjectSection metadata{*f, "ResponseMetadata"};
    f->dump_string("RequestId", s->trans_id);
    // /ResponseMetadata
    // /CreateAccessKeyResponse
  }

  // 将写入或限额检查结果转换为最终回包状态。
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this);
}


// UpdateAccessKey
// 按用户和密钥标识切换启用状态，保留密钥本身。
class RGWUpdateAccessKey_IAM : public RGWOp {
  // 状态变更的原始表单供非主区转发。
  bufferlist post_body;
  // 在目标用户的密钥映射中精确查找此键。
  std::string access_key_id;
  // 真表示启用，假表示停用，缺少状态参数仍会报错。
  bool new_status = false;
  // 持有密钥所属用户及用于冲突检测的版本信息。
  std::unique_ptr<rgw::sal::User> user;

  // 转发启停请求，成功后本地按同一目标状态更新。
  int forward_to_master(optional_yield y, const rgw::SiteConfig& site);
 public:
  // 保存包含标识和状态的请求体。
  explicit RGWUpdateAccessKey_IAM(const ceph::bufferlist& post_body)
    : post_body(post_body) {}

  // 解析必填标识和状态，再确定密钥所属用户。
  int init_processing(optional_yield y) override;
  // 在目标用户上检查更新密钥的动作。
  int verify_permission(optional_yield y) override;
  // 重读后若已处于所需状态则无需再次写入。
  void execute(optional_yield y) override;
  // 更新成功只输出请求元数据。
  void send_response() override;

  // 提供启停密钥的操作名。
  const char* name() const override { return "update_access_key"; }
  // 在请求状态中区分更新与删除密钥。
  RGWOpType get_type() override { return RGW_OP_UPDATE_ACCESS_KEY; }
};

// 在授权前把协议状态值转为布尔目标并定位所属用户。
int RGWUpdateAccessKey_IAM::init_processing(optional_yield y)
{
  // use account id from authenticated user/role. with AssumeRole, this may not
  // match the account of s->user
  rgw_account_id account_id;
  // 以认证身份的账户限定具名查询。
  if (const auto& account = s->auth.identity->get_account(); account) {
    account_id = account->id;
  } else {
    // 无账户时不能通过此操作改变密钥状态。
    return -ERR_METHOD_NOT_ALLOWED;
  }

  // 表单必须明确指定密钥标识，不默认选择签名密钥。
  access_key_id = s->info.args.get("AccessKeyId");
  // 空标识在访问用户记录前即被拒绝。
  if (access_key_id.empty()) {
    s->err.message = "Missing required element AccessKeyId";
    return -EINVAL;
  }

  // 按大小写精确识别协议状态值。
  const std::string status = s->info.args.get("Status");
  // 启用请求将目标位设为真。
  if (status == "Active") {
    new_status = true;
  } else if (status == "Inactive") {
    // 停用只改变启用位，保留对应凭据。
    new_status = false;
  } else {
    // 区分未提交状态和提交了未知值，两者都返回参数错误。
    if (status.empty()) {
      s->err.message = "Missing required element Status";
    } else {
      s->err.message = "Invalid value for Status";
    }
    return -EINVAL;
  }

  const std::string username = s->info.args.get("UserName");
  // 未指定用户名时在请求用户的密钥集合内操作。
  if (username.empty()) {
    // If you do not specify a user name, IAM determines the user name
    // implicitly based on the AWS access key ID signing the request.
    // This operation works for access keys under the AWS account.
    // Consequently, you can use this operation to manage AWS account
    // root user credentials.
    // 克隆用户后直接结束初始化，允许根用户通过此路径管理自身凭据。
    user = s->user->clone();
    return 0;
  }
  // 具名路径在读存储前拒绝非法用户名。
  if (!validate_iam_user_name(username, s->err.message)) {
    return -EINVAL;
  }

  // look up user by UserName
  const std::string& tenant = s->auth.identity->get_tenant();
  // 只在认证账户及租户内按名加载目标。
  int r = driver->load_account_user_by_name(this, y, account_id,
                                            tenant, username, &user);
  // root user is hidden from user apis
  // 判空后再区分是否为具名根用户。
  const bool is_root = (user && user->get_type() == TYPE_ROOT);
  // 根用户不能通过名称定位，按未找到实体回报。
  if (r == -ENOENT || is_root) {
    s->err.message = "No such UserName in the account";
    return -ERR_NO_SUCH_ENTITY;
  }
  // 其他驱动错误由初始化调用者处理。
  return r;
}

// 使用所属用户而非密钥标识作为策略资源。
int RGWUpdateAccessKey_IAM::verify_permission(optional_yield y)
{
  const RGWUserInfo& info = user->get_info();
  // 由实际记录生成带路径的用户 ARN。
  const std::string resource_name = make_resource_name(info);
  const rgw::ARN arn{resource_name, "user", info.account_id, true};
  // 对该资源检查密钥更新权限，拒绝时返回访问错误。
  if (verify_user_permission(this, s, arn, rgw::IAM::iamUpdateAccessKey, true)) {
    return 0;
  }
  return -EACCES;
}

// 将完整的目标和状态变更交给元数据主区。
int RGWUpdateAccessKey_IAM::forward_to_master(optional_yield y,
                                              const rgw::SiteConfig& site)
{
  RGWXMLDecoder::XMLParser parser;
  // 解析器初始化失败则不发出更新请求。
  if (!parser.init()) {
    ldpp_dout(this, 0) << "ERROR: failed to initialize xml parser" << dendl;
    return -EINVAL;
  }

  // 已在原表单中的标识、状态、用户名及协议参数不再重复传递。
  s->info.args.remove("AccessKeyId");
  s->info.args.remove("Status");
  s->info.args.remove("UserName");
  s->info.args.remove("Action");
  s->info.args.remove("Version");

  // 把表单与请求用户上下文提交给通用 IAM 转发函数。
  int r = forward_iam_request_to_master(this, site, s->user->get_info(),
                                        post_body, parser, s->info, s->err, y);
  // 主区错误向上传递，不能据此修改本地状态。
  if (r < 0) {
    ldpp_dout(this, 20) << "ERROR: forward_iam_request_to_master failed with error code: " << r << dendl;
    return r;
  }
  return 0;
}

// 在本地重试范围之外转发，每轮按最新用户快照判断是否需要写入。
void RGWUpdateAccessKey_IAM::execute(optional_yield y)
{
  const rgw::SiteConfig& site = *s->penv.site;
  // 仅非主区需要先提交远端变更。
  if (!site.is_meta_master()) {
    op_ret = forward_to_master(y, site);
    // 转发失败时跳过本地启停操作。
    if (op_ret) {
      return;
    }
  }

  // 写冲突后重新加载用户，重新检查目标密钥是否存在。
  op_ret = retry_raced_user_write(this, y, user.get(),
      [this, y] {
        RGWUserInfo& info = user->get_info();
        // 保存本轮修改前的用户状态，避免跨重试复用旧记录。
        RGWUserInfo old_info = info;

        // 按标识查找已有凭据，不能因更新而新建条目。
        auto key = info.access_keys.find(access_key_id);
        // 未找到密钥时报告实体不存在，非主区也没有成功豁免。
        if (key == info.access_keys.end()) {
          s->err.message = "No such AccessKeyId in the user";
          return -ERR_NO_SUCH_ENTITY;
        }

        // 当前状态已经满足请求时直接成功，不产生新版本。
        if (key->second.active == new_status) {
          return 0; // nothing to do, return success
        }

        // 只改启用标志，不更换秘密值或创建时间。
        key->second.active = new_status;

        constexpr bool exclusive = false;
        // 将变更前的记录交给驱动，非排他写入更新后的用户。
        return user->store_user(this, y, exclusive, &old_info);
      });
}

// 用请求元数据确认状态变更，不回显凭据。
void RGWUpdateAccessKey_IAM::send_response()
{
  // 正常写入和无需写入的成功路径共用响应。
  if (!op_ret) {
    dump_start(s); // <?xml block ?>
    Formatter* f = s->formatter;
    Formatter::ObjectSection response{*f, "UpdateAccessKeyResponse", RGW_REST_IAM_XMLNS};
    Formatter::ObjectSection metadata{*f, "ResponseMetadata"};
    f->dump_string("RequestId", s->trans_id);
    // /ResponseMetadata
    // /UpdateAccessKeyResponse
  }

  // 将目标不存在或写冲突等错误交给公共响应处理。
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this);
}

// DeleteAccessKey
// 在指定用户的密钥集合中移除一项，保留用户及其他凭据。
class RGWDeleteAccessKey_IAM : public RGWOp {
  // 保存跨区删除时需要提交的请求表单。
  bufferlist post_body;
  // 每次重读用户后都按同一标识重新查找目标。
  std::string access_key_id;
  // 持有被授权修改的用户句柄。
  std::unique_ptr<rgw::sal::User> user;

  // 将删除意图先交给主区，返回值决定能否继续本地清理。
  int forward_to_master(optional_yield y, const rgw::SiteConfig& site);
 public:
  // 操作接管一份表单副本，认证后再选择用户。
  explicit RGWDeleteAccessKey_IAM(const ceph::bufferlist& post_body)
    : post_body(post_body) {}

  // 要求密钥标识，用户名可由签名身份隐式确定。
  int init_processing(optional_yield y) override;
  // 使用所属用户 ARN 检查删除密钥的权限。
  int verify_permission(optional_yield y) override;
  // 版本冲突时在重新加载的集合中重做删除判断。
  void execute(optional_yield y) override;
  // 删除完成后仅返回请求标识或错误。
  void send_response() override;

  // 给框架提供删除访问密钥的操作名。
  const char* name() const override { return "delete_access_key"; }
  // 标记删除单项凭据的请求类型。
  RGWOpType get_type() override { return RGW_OP_DELETE_ACCESS_KEY; }
};

// 在当前账户内定位密钥所属用户，暂不查找具体密钥。
int RGWDeleteAccessKey_IAM::init_processing(optional_yield y)
{
  // use account id from authenticated user/role. with AssumeRole, this may not
  // match the account of s->user
  rgw_account_id account_id;
  // 以认证身份为准确定账户范围。
  if (const auto& account = s->auth.identity->get_account(); account) {
    account_id = account->id;
  } else {
    // 身份没有账户时即使给出密钥标识也不支持此接口。
    return -ERR_METHOD_NOT_ALLOWED;
  }

  // 从表单取得要移除的唯一标识。
  access_key_id = s->info.args.get("AccessKeyId");
  // 缺失标识时直接报错，不按用户名批量删除。
  if (access_key_id.empty()) {
    s->err.message = "Missing required element AccessKeyId";
    return -EINVAL;
  }

  const std::string username = s->info.args.get("UserName");
  // 省略用户名时允许操作当前请求用户自己的密钥。
  if (username.empty()) {
    // If you do not specify a user name, IAM determines the user name
    // implicitly based on the AWS access key ID signing the request.
    // This operation works for access keys under the AWS account.
    // Consequently, you can use this operation to manage AWS account
    // root user credentials.
    // 复制请求用户，跳过后续具名查询及根用户过滤。
    user = s->user->clone();
    return 0;
  }
  // 提供名称时先检查格式，避免用非法名称查找用户。
  if (!validate_iam_user_name(username, s->err.message)) {
    return -EINVAL;
  }

  // look up user by UserName
  const std::string& tenant = s->auth.identity->get_tenant();
  // 在认证账户和租户下加载指定用户。
  int r = driver->load_account_user_by_name(this, y, account_id,
                                            tenant, username, &user);
  // root user is hidden from user apis
  // 仅在已获得句柄的情况下判断是否为根用户。
  const bool is_root = (user && user->get_type() == TYPE_ROOT);
  // 具名根用户与不存在的用户名返回相同错误。
  if (r == -ENOENT || is_root) {
    s->err.message = "No such UserName in the account";
    return -ERR_NO_SUCH_ENTITY;
  }
  // 透传其他查询失败，不进入密钥删除阶段。
  return r;
}

// 验证调用者是否有权删除目标用户的凭据。
int RGWDeleteAccessKey_IAM::verify_permission(optional_yield y)
{
  const RGWUserInfo& info = user->get_info();
  // 根据已加载用户的实际路径和显示名构造资源。
  const std::string resource_name = make_resource_name(info);
  const rgw::ARN arn{resource_name, "user", info.account_id, true};
  // 将删除密钥动作与所属用户 ARN 一同交给策略检查。
  if (verify_user_permission(this, s, arn, rgw::IAM::iamDeleteAccessKey, true)) {
    return 0;
  }
  return -EACCES;
}

// 将删除表单交给主区，不从成功响应重建用户状态。
int RGWDeleteAccessKey_IAM::forward_to_master(optional_yield y,
                                              const rgw::SiteConfig& site)
{
  RGWXMLDecoder::XMLParser parser;
  // 初始化失败时没有发出远端删除。
  if (!parser.init()) {
    ldpp_dout(this, 0) << "ERROR: failed to initialize xml parser" << dendl;
    return -EINVAL;
  }

  // 从转发参数表去掉原正文已有的目标和协议字段。
  s->info.args.remove("AccessKeyId");
  s->info.args.remove("UserName");
  s->info.args.remove("Action");
  s->info.args.remove("Version");

  // 转发时保留请求用户身份和主区错误回填位置。
  int r = forward_iam_request_to_master(this, site, s->user->get_info(),
                                        post_body, parser, s->info, s->err, y);
  // 远端失败直接返回，不能套用后面的本地缺失豁免。
  if (r < 0) {
    ldpp_dout(this, 20) << "ERROR: forward_iam_request_to_master failed with error code: " << r << dendl;
    return r;
  }
  return 0;
}

// 主区裁定删除结果，本地冲突重试只重做用户记录变更。
void RGWDeleteAccessKey_IAM::execute(optional_yield y)
{
  const rgw::SiteConfig& site = *s->penv.site;
  // 非主区在本地查找密钥前先转发删除。
  if (!site.is_meta_master()) {
    op_ret = forward_to_master(y, site);
    // 转发失败则保留本地集合。
    if (op_ret) {
      return;
    }
  }

  // 发生版本竞争时重新读取用户，避免丢失并发加入的其他密钥。
  op_ret = retry_raced_user_write(this, y, user.get(),
      [this, y, &site] {
        RGWUserInfo& info = user->get_info();
        // 每轮保留擦除前的用户快照，供驱动比较密钥集合。
        RGWUserInfo old_info = info;

        // 在最新集合中重新定位，不能跨重载复用迭代器。
        auto key = info.access_keys.find(access_key_id);
        // 未找到时按站点区分已经删除与无此实体。
        if (key == info.access_keys.end()) {
          // 非主区先前转发已成功，因此本地缺失也算完成。
          if (!site.is_meta_master()) {
            return 0; // delete succeeded on the master
          }
          // 主区缺少该标识时返回具体的实体不存在错误。
          s->err.message = "No such AccessKeyId in the user";
          return -ERR_NO_SUCH_ENTITY;
        }

        // 仅擦除命中的一项，其余密钥继续保留。
        info.access_keys.erase(key);

        constexpr bool exclusive = false;
        // 通过非排他用户写入提交删除，冲突交由外层处理。
        return user->store_user(this, y, exclusive, &old_info);
      });
}

// 删除确认不含已移除的凭据。
void RGWDeleteAccessKey_IAM::send_response()
{
  // 成功时将事务标识放在删除响应的元数据中。
  if (!op_ret) {
    dump_start(s); // <?xml block ?>
    Formatter* f = s->formatter;
    Formatter::ObjectSection response{*f, "DeleteAccessKeyResponse", RGW_REST_IAM_XMLNS};
    Formatter::ObjectSection metadata{*f, "ResponseMetadata"};
    f->dump_string("RequestId", s->trans_id);
    // /ResponseMetadata
    // /DeleteAccessKeyResponse
  }

  // 输出最终操作状态，错误时由公共路径生成正文。
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this);
}


// ListAccessKeys
// 从已授权的用户快照按密钥标识顺序分页输出摘要。
class RGWListAccessKeys_IAM : public RGWOp {
  // 保存列表读取所依赖的用户及其密钥映射。
  std::unique_ptr<rgw::sal::User> user;
  // 游标指向下一页应包含的首条密钥。
  std::string marker;
  // 每页默认输出一百项摘要。
  int max_items = 100;

  // 防止执行和完成阶段各自发送一次响应头。
  bool started_response = false;
  // 根据执行状态选择传输方式并发送状态。
  void start_response();
 public:
  // 读取游标、页大小和目标用户。
  int init_processing(optional_yield y) override;
  // 针对整个用户资源检查列举密钥权限。
  int verify_permission(optional_yield y) override;
  // 在有序映射中定位页起点并直接输出本页。
  void execute(optional_yield y) override;
  // 仅在此前没有启动响应时补发。
  void send_response() override;

  // 提供密钥列表的操作名称。
  const char* name() const override { return "list_access_keys"; }
  // 标记当前请求只枚举密钥元数据。
  RGWOpType get_type() override { return RGW_OP_LIST_ACCESS_KEYS; }
};

// 在读取用户前解析分页约束，避免对非法页大小发起查询。
int RGWListAccessKeys_IAM::init_processing(optional_yield y)
{
  // use account id from authenticated user/role. with AssumeRole, this may not
  // match the account of s->user
  rgw_account_id account_id;
  // 取当前身份账户，供具名路径限制查找范围。
  if (const auto& account = s->auth.identity->get_account(); account) {
    account_id = account->id;
  } else {
    // 没有账户时不支持此枚举接口。
    return -ERR_METHOD_NOT_ALLOWED;
  }

  // 保存请求游标，缺省空串从映射起点开始。
  marker = s->info.args.get("Marker");

  // 按十进制解析页大小，缺省沿用一百项。
  int r = s->info.args.get_int("MaxItems", &max_items, max_items);
  // 这里只拒绝解析失败或超过一千，非正数不会进入后面的成员循环。
  if (r < 0 || max_items > 1000) {
    s->err.message = "Invalid value for MaxItems";
    return -EINVAL;
  }

  const std::string username = s->info.args.get("UserName");
  // 未指定用户名时直接使用当前请求用户。
  if (username.empty()) {
    // If you do not specify a user name, IAM determines the user name
    // implicitly based on the AWS access key ID signing the request.
    // This operation works for access keys under the AWS account.
    // Consequently, you can use this operation to manage AWS account
    // root user credentials.
    // 克隆请求句柄，允许在此路径列出根用户自己的密钥。
    user = s->user->clone();
    return 0;
  }
  // 具名查询必须先通过 IAM 用户名校验。
  if (!validate_iam_user_name(username, s->err.message)) {
    return -EINVAL;
  }

  // look up user by UserName
  const std::string& tenant = s->auth.identity->get_tenant();
  // 按认证账户和租户加载目标，后续分页只读其内存映射。
  r = driver->load_account_user_by_name(this, y, account_id,
                                        tenant, username, &user);
  // root user is hidden from user apis
  // 检查已取得的句柄是否属于隐藏的根用户。
  const bool is_root = (user && user->get_type() == TYPE_ROOT);
  // 对具名根用户和不存在的名称统一返回实体不存在。
  if (r == -ENOENT || is_root) {
    return -ERR_NO_SUCH_ENTITY;
  }
  // 保留其他读取失败的原始错误码。
  return r;
}

// 整页凭据共用一次所属用户的权限判断。
int RGWListAccessKeys_IAM::verify_permission(optional_yield y)
{
  const RGWUserInfo& info = user->get_info();
  // 用记录中的路径和名称组成用户资源。
  const std::string resource_name = make_resource_name(info);
  const rgw::ARN arn{resource_name, "user", info.account_id, true};
  // 只检查列举密钥动作，不授予修改密钥的权限。
  if (verify_user_permission(this, s, arn, rgw::IAM::iamListAccessKeys, true)) {
    return 0;
  }
  return -EACCES;
}

// 直接向响应写出一页摘要，并以首条未输出的密钥作为续页位置。
void RGWListAccessKeys_IAM::execute(optional_yield y)
{
  // 先发送响应头并记下已开始，完成阶段不再重复发送。
  start_response();
  started_response = true;

  // 开启列表文档，在摘要数组外也返回所属用户名。
  dump_start(s); // <?xml block ?>

  Formatter* f = s->formatter;
  f->open_object_section_in_ns("ListAccessKeysResponse", RGW_REST_IAM_XMLNS);
  f->open_object_section("ListAccessKeysResult");
  encode_json("UserName", user->get_display_name(), f);
  f->open_array_section("AccessKeyMetadata");

  // 使用初始化时加载并通过鉴权的同一份用户数据。
  const RGWUserInfo& info = user->get_info();

  // 从首个不小于游标的键开始，恰好等于游标的条目也要返回。
  auto key = info.access_keys.lower_bound(marker);
  // 每输出一项同步推进计数和迭代器，到达页上限或集合末尾就停止。
  for (int i = 0; i < max_items && key != info.access_keys.end(); ++i, ++key) {
    f->open_object_section("member");
    // 每个成员附带用户名和公开摘要，不包含秘密值。
    encode_json("UserName", user->get_display_name(), f);
    dump_access_key(key->second, f);
    f->close_section(); // member
  }

  f->close_section(); // AccessKeyMetadata

  // 循环退出时迭代器仍有效就说明还有未输出的记录。
  const bool truncated = (key != info.access_keys.end());
  f->dump_bool("IsTruncated", truncated);
  // 只有截断时才返回下一页起始标识，页大小为零时游标可能不前进。
  if (truncated) {
    f->dump_string("Marker", key->second.id);
  }

  f->close_section(); // ListAccessKeysResult
  f->close_section(); // ListAccessKeysResponse
  // 刷出完整列表并重置格式器，结束本次分页响应。
  rgw_flush_formatter_and_reset(s, f);
}

// 在正文输出前选定状态码和传输方式。
void RGWListAccessKeys_IAM::start_response()
{
  // 正常枚举使用分块传输，错误时不指定正文长度。
  const int64_t proposed_content_length =
      op_ret ? NO_CONTENT_LENGTH : CHUNKED_TRANSFER_ENCODING;

  // 把操作结果写入请求状态，随后按请求格式结束响应头。
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this, to_mime_type(s->format), proposed_content_length);
}

// 完成阶段避免再次写入已发出的分页结果。
void RGWListAccessKeys_IAM::send_response()
{
  // 执行阶段尚未开始发送时才走补发路径。
  if (!started_response) { // errored out before execute() wrote anything
    start_response();
  }
}


// 分派表命中创建用户时构造持有原表单的操作，生命周期交给请求处理器。
RGWOp* make_iam_create_user_op(const ceph::bufferlist& post_body) {
  return new RGWCreateUser_IAM(post_body);
}
// 用户查询只依赖稍后绑定的请求状态。
RGWOp* make_iam_get_user_op(const ceph::bufferlist&) {
  return new RGWGetUser_IAM;
}
// 为改名及路径变更保留可转发的表单。
RGWOp* make_iam_update_user_op(const ceph::bufferlist& post_body) {
  return new RGWUpdateUser_IAM(post_body);
}
// 构造删除用户操作，非主区仍需原始请求体。
RGWOp* make_iam_delete_user_op(const ceph::bufferlist& post_body) {
  return new RGWDeleteUser_IAM(post_body);
}
// 每个列表请求独立维护游标及响应发送状态。
RGWOp* make_iam_list_users_op(const ceph::bufferlist&) {
  return new RGWListUsers_IAM;
}

// 将创建密钥的表单交给操作，供非主区向主区提交。
RGWOp* make_iam_create_access_key_op(const ceph::bufferlist& post_body) {
  return new RGWCreateAccessKey_IAM(post_body);
}
// 为启停密钥创建独立操作并保存原始参数。
RGWOp* make_iam_update_access_key_op(const ceph::bufferlist& post_body) {
  return new RGWUpdateAccessKey_IAM(post_body);
}
// 把删除凭据的请求体保留到跨区执行阶段。
RGWOp* make_iam_delete_access_key_op(const ceph::bufferlist& post_body) {
  return new RGWDeleteAccessKey_IAM(post_body);
}
// 枚举密钥只使用用户快照和请求参数，无需复制正文。
RGWOp* make_iam_list_access_keys_op(const ceph::bufferlist& unused) {
  return new RGWListAccessKeys_IAM;
}
