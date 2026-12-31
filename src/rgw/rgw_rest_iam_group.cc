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

#include "rgw_rest_iam_group.h"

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


// 为权限检查拼出组资源名，路径与名称共同参与策略匹配。
static std::string make_resource_name(const RGWGroupInfo& info)
{
  std::string_view path = info.path;
  // 空路径按根路径参与拼接，局部视图的调整不会改写组记录。
  if (path.empty()) {
    path = "/";
  }
  // 路径已带末尾斜杠，直接追加组名即可。
  return string_cat_reserve(path, info.name);
}

// 创建、更新和查询共用同一组字段布局。
static void dump_iam_group(const RGWGroupInfo& info, Formatter* f)
{
  // 路径和组名可变，组 ID 在改名后仍用于关联成员。
  encode_json("Path", info.path, f);
  encode_json("GroupName", info.name, f);
  encode_json("GroupId", info.id, f);
  // 从当前记录生成对外 ARN，让响应反映更新后的名称和路径。
  encode_json("Arn", iam_group_arn(info), f);
}

// 将成员记录投影为 GetGroup 所需的 IAM 用户字段。
static void dump_iam_user(const RGWUserInfo& info, Formatter* f)
{
  encode_json("Path", info.path, f);
  // 账户用户名取显示名，另用 UserId 标识底层用户。
  encode_json("UserName", info.display_name, f);
  encode_json("UserId", info.user_id, f);
  // 用成员自身的信息生成 ARN，不能套用请求者的身份。
  encode_json("Arn", iam_user_arn(info), f);
}


// CreateGroup
// 创建操作先以拟用的组资源鉴权，再确定跨区域共用的组 ID。
class RGWCreateGroup_IAM : public RGWOp {
  // 保存入口读出的 POST 正文，转发时无需再读客户端连接。
  bufferlist post_body;
  // 初始化填入账户和组名，执行时补齐租户与 ID，回包复用这份记录。
  RGWGroupInfo info;

  // 成功时把主区域返回的组 ID 写入调用方提供的字符串。
  int forward_to_master(optional_yield y, const rgw::SiteConfig& site, std::string& uid);
 public:
  // 工厂传入的正文由操作对象按值持有，供认证后的执行阶段使用。
  explicit RGWCreateGroup_IAM(const ceph::bufferlist& post_body)
    : post_body(post_body) {}

  // 从已认证身份和表单建立待创建资源。
  int init_processing(optional_yield y) override;
  // 检查请求者能否在指定路径创建该组。
  int verify_permission(optional_yield y) override;
  // 检查组数限制并把存储结果留在 op_ret。
  void execute(optional_yield y) override;
  // 由 complete 调用，根据写入结果选择组详情或错误正文。
  void send_response() override;

  // 请求跟踪使用操作名标识创建阶段。
  const char* name() const override { return "create_group"; }
  // 请求上下文以此枚举记录具体的 IAM 操作。
  RGWOpType get_type() override { return RGW_OP_CREATE_GROUP; }
};

// 在访问存储前确定创建所属的账户和合法的资源名。
int RGWCreateGroup_IAM::init_processing(optional_yield y)
{
  // use account id from authenticated user/role. with AssumeRole, this may not
  // match the account of s->user
  // 以当前身份绑定的账户为准，扮演角色后可能与原用户所属账户不同。
  if (const auto& account = s->auth.identity->get_account(); account) {
    info.account_id = account->id;
  } else {
    // 无账户身份不能创建账户级 IAM 组。
    return -ERR_METHOD_NOT_ALLOWED;
  }

  // 入口已将 POST 参数解析到请求上下文，未指定路径时使用根目录。
  info.path = s->info.args.get("Path");
  if (info.path.empty()) {
    info.path = "/";
  // 显式路径须满足长度和首尾斜杠等约束，失败原因保留给错误响应。
  } else if (!validate_iam_path(info.path, s->err.message)) {
    return -EINVAL;
  }

  // 组名必填，校验长度和字符集后才能拼接资源 ARN。
  info.name = s->info.args.get("GroupName");
  if (!validate_iam_group_name(info.name, s->err.message)) {
    return -EINVAL;
  }

  return 0;
}

// 只按将要创建的资源检查权限，此时还没有持久化组 ID。
int RGWCreateGroup_IAM::verify_permission(optional_yield y)
{
  // 把路径和组名放入当前账户的 IAM 组 ARN。
  const std::string resource_name = make_resource_name(info);
  const rgw::ARN arn{resource_name, "group", info.account_id, true};
  // 末参数要求策略判定允许，未命中时不回退到用户 ACL。
  if (verify_user_permission(this, s, arn, rgw::IAM::iamCreateGroup, true)) {
    return 0;
  }
  // 将拒绝交给上层处理，管理员身份的例外由请求框架判断。
  return -EACCES;
}

// 转发创建请求并沿成功响应的 XML 层级取出主区域分配的 ID。
int RGWCreateGroup_IAM::forward_to_master(optional_yield y,
                                         const rgw::SiteConfig& site,
                                         std::string& id)
{
  RGWXMLDecoder::XMLParser parser;
  // 解析器初始化失败时尚未发出创建请求。
  if (!parser.init()) {
    ldpp_dout(this, 0) << "ERROR: failed to initialize xml parser" << dendl;
    return -EINVAL;
  }

  // 正文已携带这些表单字段，转发前移除请求参数中的重复项。
  s->info.args.remove("GroupName");
  s->info.args.remove("Path");
  s->info.args.remove("Action");
  s->info.args.remove("Version");

  // 用请求用户信息转发原正文，等待主区域响应并将错误详情写回请求状态。
  int r = forward_iam_request_to_master(this, site, s->user->get_info(),
                                        post_body, parser, s->info, s->err, y);
  // 转发或解析失败时保留原错误，不能继续用本地候选 ID 建组。
  if (r < 0) {
    ldpp_dout(this, 20) << "ERROR: forward_iam_request_to_master failed with error code: " << r << dendl;
    return r;
  }

  // 先确认响应属于创建组操作，缺少外层节点时无法确认返回结构。
  XMLObj* response = parser.find_first("CreateGroupResponse");;
  if (!response) {
    ldpp_dout(this, 5) << "ERROR: unexpected xml: CreateGroupResponse" << dendl;
    return -EINVAL;
  }

  // 只在结果节点内查找新组，排除同级的请求元数据。
  XMLObj* result = response->find_first("CreateGroupResult");
  if (!result) {
    ldpp_dout(this, 5) << "ERROR: unexpected xml: CreateGroupResult" << dendl;
    return -EINVAL;
  }

  // 缺少组节点时即使 HTTP 成功也不能取得权威 ID。
  XMLObj* group = result->find_first("Group");
  if (!group) {
    ldpp_dout(this, 5) << "ERROR: unexpected xml: Group" << dendl;
    return -EINVAL;
  }

  try {
    // 必填解码直接覆盖候选 ID，主区域可能已完成创建。
    RGWXMLDecoder::decode_xml("GroupId", id, group, true);
  // 缺失或无法解码时终止本地创建，这里没有远端回滚。
  } catch (RGWXMLDecoder::err& err) {
    ldpp_dout(this, 5) << "ERROR: unexpected xml: GroupId" << dendl;
    return -EINVAL;
  }

  ldpp_dout(this, 4) << "group id decoded from forwarded response is " << id << dendl;
  return 0;
}

// 先在当前区域检查账户限制，再协调组标识并独占创建。
void RGWCreateGroup_IAM::execute(optional_yield y)
{
  {
    // check the current group count against account limit
    RGWAccountInfo account;
    rgw::sal::Attrs attrs; // unused
    RGWObjVersionTracker objv; // unused
    // 按认证账户读取组数上限，本次不更新账户属性或版本。
    op_ret = driver->load_account_by_id(this, y, info.account_id,
                                        account, attrs, objv);
    // 这里仅记录读取失败，后续计数或写入可能覆盖此次错误。
    if (op_ret < 0) {
      ldpp_dout(this, 4) << "failed to load iam account "
          << info.account_id << ": " << cpp_strerror(op_ret) << dendl;
    }

    // 上限为零也要检查，只有负数才跳过计数。
    if (account.max_groups >= 0) { // max_groups < 0 means unlimited
      uint32_t count = 0;
      // 统计账户已有组数，计数和后面的创建是两次独立调用。
      op_ret = driver->count_account_groups(this, y, info.account_id, count);
      // 无法确定已用数量时保留计数错误并停止创建。
      if (op_ret < 0) {
        ldpp_dout(this, 4) << "failed to count groups for iam account "
            << info.account_id << ": " << cpp_strerror(op_ret) << dendl;
        return;
      }
      // 达到上限即没有新名额，把实际限制写入 IAM 错误消息。
      if (std::cmp_greater_equal(count, account.max_groups)) {
        s->err.message = fmt::format("Group limit {} exceeded",
                                     account.max_groups);
        op_ret = -ERR_LIMIT_EXCEEDED;
        return;
      }
    }
  }

  // generate group id. forward_to_master() may overwrite this
  uuid_d uuid;
  // 本地先生成随机标识，主区域直接使用该值。
  uuid.generate_random();
  info.id = uuid.to_string();
  // 组的租户沿用当前认证身份，供后续按租户定位成员。
  info.tenant = s->auth.identity->get_tenant();

  const rgw::SiteConfig& site = *s->penv.site;
  // 非元数据主区域先转发，成功后才用返回的 ID 写本地副本。
  if (!site.is_meta_master()) {
    op_ret = forward_to_master(y, site, info.id);
    // 主区域报错或结果缺失均跳过本地写入。
    if (op_ret) {
      return;
    }
  }

  rgw::sal::Attrs attrs;
  RGWObjVersionTracker objv;
  // 为新组生成写版本，初始属性为空。
  objv.generate_new_write_ver(get_cct());
  // 独占创建不提供旧记录，不能把同名冲突当成更新。
  constexpr bool exclusive = true;
  // 保存驱动的最终返回码，RADOS 后端写组后还需记录元数据日志。
  op_ret = driver->store_group(this, y, info, attrs, objv, exclusive, nullptr);
}

// 将创建结果转换成 IAM 响应，失败时跳过成功正文。
void RGWCreateGroup_IAM::send_response()
{
  // 仅在执行成功后打开 XML 结果节点。
  if (!op_ret) {
    dump_start(s); // <?xml block ?>
    Formatter* f = s->formatter;
    Formatter::ObjectSection response{*f, "CreateGroupResponse", RGW_REST_IAM_XMLNS};
    {
      Formatter::ObjectSection result{*f, "CreateGroupResult"};
      Formatter::ObjectSection group{*f, "Group"};
      // 输出最终采用的 ID，转发场景下该值来自主区域。
      dump_iam_group(info, f);
      // /Group
      // /CreateGroupResult
    }
    // 结果节点已关闭，请求标识作为同级元数据返回。
    Formatter::ObjectSection metadata{*f, "ResponseMetadata"};
    f->dump_string("RequestId", s->trans_id);
    // /ResponseMetadata
    // /CreateGroupResponse
  }

  // 把执行结果映射到请求的 HTTP 状态和协议错误。
  set_req_state_err(s, op_ret);
  // 先输出状态，再由公共响应逻辑补齐错误正文并刷新格式化缓冲。
  dump_errno(s);
  end_header(s, this);
}


// GetGroup
// 查询操作先加载组，再在授权后读取成员页。
class RGWGetGroup_IAM : public RGWOp {
  // 认证账户限定按名称查组的范围。
  rgw_account_id account_id;
  // 组记录既提供鉴权路径，也提供成员查询所需的稳定 ID。
  RGWGroupInfo info;
  // 成员列表的续页位置由客户端从上一页原样传回。
  std::string marker;
  // 每页默认请求一百名成员。
  int max_items = 100;
  // 驱动返回的成员和下一页标记保留到响应阶段。
  rgw::sal::UserList listing;
 public:
  // 解析页参数并查出组记录，找不到组时提前返回。
  int init_processing(optional_yield y) override;
  // 按目标组检查读取组和成员的权限。
  int verify_permission(optional_yield y) override;
  // 只为通过鉴权的组查询一页成员。
  void execute(optional_yield y) override;
  // 合并组详情、用户数组和分页信息。
  void send_response() override;

  // 跟踪名称对应单组读取请求。
  const char* name() const override { return "get_group"; }
  // 以单组查询类型区分账户列举操作。
  RGWOpType get_type() override { return RGW_OP_GET_GROUP; }
};

// 在成员查询前校验组名、分页参数并解析目标组。
int RGWGetGroup_IAM::init_processing(optional_yield y)
{
  // 组名只在认证账户内查找，缺少账户时拒绝该方法。
  if (const auto& account = s->auth.identity->get_account(); account) {
    account_id = account->id;
  } else {
    return -ERR_METHOD_NOT_ALLOWED;
  }

  // 在查组前拒绝缺失或格式非法的名称。
  const std::string name = s->info.args.get("GroupName");
  if (!validate_iam_group_name(name, s->err.message)) {
    return -EINVAL;
  }

  // 空标记从第一页开始，非空标记交给成员索引解释。
  marker = s->info.args.get("Marker");

  // 缺省时沿用一百条，显式检查解析失败和超过一千条的情形。
  int r = s->info.args.get_int("MaxItems", &max_items, max_items);
  if (r < 0 || max_items > 1000) {
    s->err.message = "Invalid value for MaxItems";
    return -EINVAL;
  }

  rgw::sal::Attrs attrs_ignored;
  RGWObjVersionTracker objv_ignored;
  // 只保留组信息，读操作无需用属性和版本回写。
  r = driver->load_group_by_name(this, y, account_id, name, info,
                                 attrs_ignored, objv_ignored);
  // 把存储层的缺失转换成 IAM 实体不存在，其余结果原样返回。
  if (r == -ENOENT) {
    s->err.message = "No such GroupName in the account";
    return -ERR_NO_SUCH_ENTITY;
  }
  return r;
}

// 成员列表随组一起授权，无需逐一对返回的用户调用此方法。
int RGWGetGroup_IAM::verify_permission(optional_yield y)
{
  // 使用存储中的路径构造组 ARN，调用者只需提供组名。
  const std::string resource_name = make_resource_name(info);
  const rgw::ARN arn{resource_name, "group", account_id, true};
  // 要求策略允许 GetGroup，未获允许时返回访问拒绝。
  if (verify_user_permission(this, s, arn, rgw::IAM::iamGetGroup, true)) {
    return 0;
  }
  return -EACCES;
}

// 根据已加载的组 ID 和认证租户读取成员。
void RGWGetGroup_IAM::execute(optional_yield y)
{
  const auto& tenant = s->auth.identity->get_tenant();
  // 驱动用组 ID 定位索引，RADOS 再按租户加载用户并跳过已消失的记录。
  op_ret = driver->list_group_users(this, y, tenant, info.id,
                                    marker, max_items, listing);
}

// 成员读取完成后才组装 GetGroup 响应。
void RGWGetGroup_IAM::send_response()
{
  // 列成员失败时也不单独发送已查出的组详情。
  if (!op_ret) {
    dump_start(s); // <?xml block ?>
    Formatter* f = s->formatter;
    Formatter::ObjectSection response{*f, "GetGroupResponse", RGW_REST_IAM_XMLNS};
    {
      Formatter::ObjectSection result{*f, "GetGroupResult"};
      {
        Formatter::ObjectSection Group{*f, "Group"};
        // 先输出所属组，随后在同一结果下列出成员。
        dump_iam_group(info, f);
      } // /Group
      {
        Formatter::ArraySection users{*f, "Users"};
        // 每条实际加载到的用户记录对应一个成员节点。
        for (const auto& user : listing.users) {
          Formatter::ObjectSection result{*f, "member"};
          dump_iam_user(user, f);
        } // /member
      } // /Users
      // 后续页由驱动返回的标记决定，不能仅比较成员数和页大小。
      const bool is_truncated = !listing.next_marker.empty();
      f->dump_bool("IsTruncated", is_truncated);
      // 只有截断页才返回下一次请求所需的标记。
      if (is_truncated) {
        f->dump_string("Marker", listing.next_marker);
      }
      // /GetGroupResult
    }
    // 将本次查询的事务标识放到结果节点之外。
    Formatter::ObjectSection metadata{*f, "ResponseMetadata"};
    f->dump_string("RequestId", s->trans_id);
    // /ResponseMetadata
    // /GetGroupResponse
  }

  // 用列成员的返回码确定状态并刷新成功或错误正文。
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this);
}


// UpdateGroup
// 改名和迁移路径共用一次带版本检查的组更新。
class RGWUpdateGroup_IAM : public RGWOp {
  // 保留原始修改请求，以便先在主区域执行。
  bufferlist post_body;
  // 空值表示沿用每次读到的当前路径。
  std::string new_path;
  // 新名称与定位旧组的 GroupName 分开保存。
  std::string new_name;
  // 鉴权使用原组信息，写入时才应用变更。
  RGWGroupInfo info;
  // 写回时保留与改名无关的策略等属性。
  rgw::sal::Attrs attrs;
  // 记录读版本，用于发现读取后发生的并发修改。
  RGWObjVersionTracker objv;

  // 转发只需确认更新结果，无需重新分配组 ID。
  int forward_to_master(optional_yield y, const rgw::SiteConfig& site);
 public:
  // 保存表单副本，后续清理转发参数不会丢失新旧名称。
  explicit RGWUpdateGroup_IAM(const ceph::bufferlist& post_body)
    : post_body(post_body) {}

  // 根据原名加载待修改的组及其版本。
  int init_processing(optional_yield y) override;
  // 在改名之前检查原资源上的更新权限。
  int verify_permission(optional_yield y) override;
  // 仅在目标值与当前值不同时写回。
  void execute(optional_yield y) override;
  // 成功时返回变更后的组详情。
  void send_response() override;

  // 请求跟踪以更新操作名记录本次改动。
  const char* name() const override { return "update_group"; }
  // 路径和名称变更共用更新组类型。
  RGWOpType get_type() override { return RGW_OP_UPDATE_GROUP; }
};

// 区分可省略的新值和必须用于查找的原组名。
int RGWUpdateGroup_IAM::init_processing(optional_yield y)
{
  rgw_account_id account_id;
  // 从当前身份确定原组所在账户，无账户时拒绝更新。
  if (const auto& account = s->auth.identity->get_account(); account) {
    account_id = account->id;
  } else {
    return -ERR_METHOD_NOT_ALLOWED;
  }

  // 只校验非空新路径，显式传入根路径可将组移回根目录。
  new_path = s->info.args.get("NewPath");
  if (!new_path.empty() && !validate_iam_path(new_path, s->err.message)) {
    return -EINVAL;
  }

  // 修改名称时要求新值符合创建组时的命名规则。
  new_name = s->info.args.get("NewGroupName");
  if (!new_name.empty() &&
      !validate_iam_group_name(new_name, s->err.message)) {
    return -EINVAL;
  }

  // 原名是查找键，此处只检查它是否缺失。
  const std::string name = s->info.args.get("GroupName");
  if (name.empty()) {
    s->err.message = "Missing required element GroupName";
    return -EINVAL;
  }

  // 一次加载原组、属性和读版本，为后续条件写保留基准。
  int r = driver->load_group_by_name(this, y, account_id, name,
                                     info, attrs, objv);
  // 未找到旧名时返回实体不存在，不能借更新创建组。
  if (r == -ENOENT) {
    s->err.message = "No such GroupName in the account";
    return -ERR_NO_SUCH_ENTITY;
  }
  return r;
}

// 授权依据是变更前的组 ARN。
int RGWUpdateGroup_IAM::verify_permission(optional_yield y)
{
  // 从已加载记录取路径和名称，此时尚未覆盖为请求的新值。
  const std::string resource_name = make_resource_name(info);
  const rgw::ARN arn{resource_name, "group", info.account_id, true};
  // 更新动作必须通过策略检查，否则向框架返回访问拒绝。
  if (verify_user_permission(this, s, arn, rgw::IAM::iamUpdateGroup, true)) {
    return 0;
  }
  return -EACCES;
}

// 将新旧字段随原始请求交给主区域处理。
int RGWUpdateGroup_IAM::forward_to_master(optional_yield y, const rgw::SiteConfig& site)
{
  RGWXMLDecoder::XMLParser parser;
  // 无法解析主区域回包时提前返回参数错误。
  if (!parser.init()) {
    ldpp_dout(this, 0) << "ERROR: failed to initialize xml parser" << dendl;
    return -EINVAL;
  }

  // 同时移除定位字段和变更字段，避免与正文重复传递。
  s->info.args.remove("NewPath");
  s->info.args.remove("NewGroupName");
  s->info.args.remove("GroupName");
  s->info.args.remove("Action");
  s->info.args.remove("Version");

  // 共享转发逻辑检查主区域的 HTTP 状态和 XML 响应。
  int r = forward_iam_request_to_master(this, site, s->user->get_info(),
                                        post_body, parser, s->info, s->err, y);
  // 远端失败直接阻止本地改名。
  if (r < 0) {
    ldpp_dout(this, 20) << "ERROR: forward_iam_request_to_master failed with error code: " << r << dendl;
    return r;
  }
  return 0;
}

// 主区域处理和本地版本重试分开，发生竞争时只重做本地修改。
void RGWUpdateGroup_IAM::execute(optional_yield y)
{
  const rgw::SiteConfig& site = *s->penv.site;
  // 非主区域先等待转发结果，失败时保留原组记录。
  if (!site.is_meta_master()) {
    op_ret = forward_to_master(y, site);
    if (op_ret) {
      return;
    }
  }

  // 遇到 ECANCELED 时按组 ID 重读并最多重试十轮，耗尽后报告并发修改。
  op_ret = retry_raced_group_write(this, y, driver, info, attrs, objv,
      [this, y] {
        // 每轮重新保存修改前的快照，供比较和维护旧名称索引。
        const RGWGroupInfo old_info = info;

        // 仅覆盖显式提供的路径，保留并发写入的其他字段。
        if (!new_path.empty()) {
          info.path = new_path;
        }
        // 未要求改名时沿用这一轮读到的名称。
        if (!new_name.empty()) {
          info.name = new_name;
        }

        // 包括重试后目标已达成的情况，两个字段都相同就免写。
        if (info.path == old_info.path &&
            info.name == old_info.name) {
          return 0; // nothing to do, return success
        }

        // 更新允许写已有对象，旧记录供驱动识别名称变化。
        constexpr bool exclusive = false;
        // 用本轮版本提交，冲突由外层重新加载后再计算。
        return driver->store_group(this, y, info, attrs, objv,
                                   exclusive, &old_info);
      });
}

// 根据最后一轮更新结果生成响应。
void RGWUpdateGroup_IAM::send_response()
{
  // 真正写入和无需变更两条成功路径都返回组信息。
  if (!op_ret) {
    dump_start(s); // <?xml block ?>
    Formatter* f = s->formatter;
    Formatter::ObjectSection response{*f, "UpdateGroupResponse", RGW_REST_IAM_XMLNS};
    {
      Formatter::ObjectSection result{*f, "UpdateGroupResult"};
      Formatter::ObjectSection group{*f, "Group"};
      // 返回当前快照中的名称与路径，组 ID 保持不变。
      dump_iam_group(info, f);
      // /Group
      // /UpdateGroupResult
    }
    Formatter::ObjectSection metadata{*f, "ResponseMetadata"};
    f->dump_string("RequestId", s->trans_id);
    // /ResponseMetadata
    // /UpdateGroupResponse
  }

  // 统一输出更新状态，失败时由公共逻辑生成错误正文。
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this);
}


// DeleteGroup
// 删除组要协调主区域判空和本地按版本删除。
class RGWDeleteGroup_IAM : public RGWOp {
  // 原始删除表单随请求保留至转发结束。
  bufferlist post_body;
  // 名称用于鉴权，稳定 ID 用于探查成员并删除组。
  RGWGroupInfo info;
  // 组属性包含删除前必须检查的两类策略。
  rgw::sal::Attrs attrs;
  // 以读版本检测判空期间组记录是否变化。
  RGWObjVersionTracker objv;

  // 由主区域先决定删除是否成立。
  int forward_to_master(optional_yield y, const rgw::SiteConfig& site);
  // 任一类策略或成员仍存在时返回删除冲突。
  int check_empty(optional_yield y);
 public:
  // 从分派器接收正文，供非主区域重放删除请求。
  explicit RGWDeleteGroup_IAM(const ceph::bufferlist& post_body)
    : post_body(post_body) {}

  // 取得删除目标及其属性快照。
  int init_processing(optional_yield y) override;
  // 检查指定组上的删除权限。
  int verify_permission(optional_yield y) override;
  // 重试冲突写并按所在区域解释目标缺失。
  void execute(optional_yield y) override;
  // 成功时仅需确认请求，无组详情可返回。
  void send_response() override;

  // 跟踪名称标识整组删除。
  const char* name() const override { return "delete_group"; }
  // 将整组删除与仅删除策略区分开。
  RGWOpType get_type() override { return RGW_OP_DELETE_GROUP; }
};

// 在执行前按账户和组名取得待删除版本。
int RGWDeleteGroup_IAM::init_processing(optional_yield y)
{
  rgw_account_id account_id;
  // 删除范围来自认证身份，缺少账户时不能定位组。
  if (const auto& account = s->auth.identity->get_account(); account) {
    account_id = account->id;
  } else {
    return -ERR_METHOD_NOT_ALLOWED;
  }

  // 原组名不可缺失，空值直接作为参数错误返回。
  const std::string name = s->info.args.get("GroupName");
  if (name.empty()) {
    s->err.message = "Missing required element GroupName";
    return -EINVAL;
  }

  // 同时读取组属性，避免在首次判空前重复读取组。
  int r = driver->load_group_by_name(this, y, account_id, name,
                                     info, attrs, objv);
  // 此时尚未转发，任何区域首次查不到组都返回实体不存在。
  if (r == -ENOENT) {
    s->err.message = "No such GroupName in the account";
    return -ERR_NO_SUCH_ENTITY;
  }
  return r;
}

// 以实际查到的组作为删除授权目标。
int RGWDeleteGroup_IAM::verify_permission(optional_yield y)
{
  // 组路径取自存储，防止仅以短名称匹配策略。
  const std::string resource_name = make_resource_name(info);
  const rgw::ARN arn{resource_name, "group", info.account_id, true};
  // 策略未允许删除该组时返回权限错误。
  if (verify_user_permission(this, s, arn, rgw::IAM::iamDeleteGroup, true)) {
    return 0;
  }
  return -EACCES;
}

// 请主区域执行删除，转发成功后本地仍需清理副本。
int RGWDeleteGroup_IAM::forward_to_master(optional_yield y, const rgw::SiteConfig& site)
{
  RGWXMLDecoder::XMLParser parser;
  // 在发出请求前准备解析器，初始化失败即退出。
  if (!parser.init()) {
    ldpp_dout(this, 0) << "ERROR: failed to initialize xml parser" << dendl;
    return -EINVAL;
  }

  // 删除表单已有组名、动作与版本，清掉对应请求参数。
  s->info.args.remove("GroupName");
  s->info.args.remove("Action");
  s->info.args.remove("Version");

  // 等待主区域检查依赖并返回结果，沿用本次请求的错误容器。
  int r = forward_iam_request_to_master(this, site, s->user->get_info(),
                                        post_body, parser, s->info, s->err, y);
  // 将远端删除冲突等错误传回执行阶段。
  if (r < 0) {
    ldpp_dout(this, 20) << "ERROR: forward_iam_request_to_master failed with error code: " << r << dendl;
    return r;
  }
  return 0;
}

// 在每次删除尝试前检查当前快照是否还有依赖。
int RGWDeleteGroup_IAM::check_empty(optional_yield y)
{
  // 非主区域沿用主区域的判定，避免滞后的本地关系阻止清理。
  if (!s->penv.site->is_meta_master()) {
    // only check on the master zone. if a forwarded DeleteGroup request
    // succeeds on the master zone, it needs to succeed here too
    return 0;
  }

  // verify that all policies are removed first
  // 未设置内联策略属性时直接检查托管策略。
  if (auto p = attrs.find(RGW_ATTR_IAM_POLICY); p != attrs.end()) {
    std::map<std::string, std::string> policies;
    try {
      // 解码名称到文档的映射，属性存在也可能只编码了空表。
      decode(policies, p->second);
    // 无法解码就无法确认组为空，按存储错误终止删除。
    } catch (const buffer::error&) {
      ldpp_dout(this, 0) << "ERROR: failed to decode group policies" << dendl;
      return -EIO;
    }

    // 还有内联策略时要求调用者先逐项删除。
    if (!policies.empty()) {
      s->err.message = "The group cannot be deleted until all group policies are removed";
      return -ERR_DELETE_CONFLICT;
    }
  }
  // 托管策略引用独立存放，内联策略为空仍须检查该集合。
  if (auto p = attrs.find(RGW_ATTR_MANAGED_POLICY); p != attrs.end()) {
    rgw::IAM::ManagedPolicies policies;
    try {
      // 读取关联的 ARN 集合，损坏的属性不能当作已全部解除。
      decode(policies, p->second);
    } catch (const buffer::error&) {
      ldpp_dout(this, 0) << "ERROR: failed to decode managed policies" << dendl;
      return -EIO;
    }

    // 至少一个 ARN 仍在集合中就返回删除冲突。
    if (!policies.arns.empty()) {
      s->err.message = "The group cannot be deleted until all managed policies are detached";
      return -ERR_DELETE_CONFLICT;
    }
  }

  // check that group has no users
  // 成员索引按组 ID 定位，读取用户信息还需要认证租户。
  const std::string& tenant = s->auth.identity->get_tenant();
  rgw::sal::UserList listing;
  // 从头只请求一条成员记录，组版本检查不覆盖独立的用户索引。
  int r = driver->list_group_users(this, y, tenant, info.id, "", 1, listing);
  // 列举出错时禁止把未取得结果解释成空组。
  if (r < 0) {
    return r;
  }

  // 只检查这一页实际返回的用户，不沿下一页标记继续扫描。
  if (listing.users.size()) {
    s->err.message = "The group cannot be deleted until all users are removed";
    return -ERR_DELETE_CONFLICT;
  }

  return 0;
}

// 先完成必要的转发，再在本区域尝试删除指定版本。
void RGWDeleteGroup_IAM::execute(optional_yield y)
{
  const rgw::SiteConfig& site = *s->penv.site;
  // 若主区域未确认成功，本地不进入判空和删除阶段。
  if (!site.is_meta_master()) {
    op_ret = forward_to_master(y, site);
    if (op_ret) {
      return;
    }
  }

  // 发生版本冲突后按 ID 重读组及属性，重新执行整个回调。
  op_ret = retry_raced_group_write(this, y, driver, info, attrs, objv,
      [this, y] {
        // 重试也要检查新版本的策略，不能沿用上轮的判空结果。
        if (int r = check_empty(y); r < 0) {
          return r;
        }
        // 将本轮读版本交给驱动，删除与之前的成员查询分属不同调用。
        return driver->remove_group(this, y, info, objv);
      });

  // 此处处理执行期间的缺失，与初始化时查不到组的语义不同。
  if (op_ret == -ENOENT) {
    // 转发成功后本地已无目标即符合预期，主区域仍须报告缺失。
    if (!site.is_meta_master()) {
      // delete succeeded on the master, return that success here too
      op_ret = 0;
    } else {
      s->err.message = "No such GroupName in the account";
      op_ret = -ERR_NO_SUCH_ENTITY;
    }
  }
}

// 删除完成后只返回请求标识或对应的 IAM 错误。
void RGWDeleteGroup_IAM::send_response()
{
  // 不再序列化删除前的组快照。
  if (!op_ret) {
    dump_start(s); // <?xml block ?>
    Formatter* f = s->formatter;
    Formatter::ObjectSection response{*f, "DeleteGroupResponse", RGW_REST_IAM_XMLNS};
    Formatter::ObjectSection metadata{*f, "ResponseMetadata"};
    f->dump_string("RequestId", s->trans_id);
    // /ResponseMetadata
    // /DeleteGroupResponse
  }

  // 将冲突、缺失或成功映射为最终响应并结束报头。
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this);
}


// ListGroups
// 在执行阶段分块输出账户组列表，完成阶段只补发尚未开始的响应。
class RGWListGroups_IAM : public RGWOp {
  // 用认证账户限定列表索引和授权资源。
  rgw_account_id account_id;
  // 输入标记由上一次列组响应提供。
  std::string marker;
  // 路径前缀只用于筛选列表记录。
  std::string path_prefix;
  // 默认每页最多请求一百个组。
  int max_items = 100;

  // 标记是否已开始写报头，防止完成阶段重复输出。
  bool started_response = false;
  // 确定传输方式并为成功页打开数组。
  void start_response();
  // 收束数组并输出下一页位置。
  void end_response(std::string_view next_marker);
  // 只在调用期间借用这批组记录。
  void send_response_data(std::span<RGWGroupInfo> groups);
 public:
  // 读取账户范围、路径过滤条件和页大小。
  int init_processing(optional_yield y) override;
  // 在读取索引前检查账户范围的列组权限。
  int verify_permission(optional_yield y) override;
  // 读取一页并依次输出组和分页尾部。
  void execute(optional_yield y) override;
  // 执行阶段尚未输出时负责发送错误。
  void send_response() override;

  // 跟踪名称对应账户下的组列表。
  const char* name() const override { return "list_groups"; }
  // 该枚举区分按账户和按用户列组。
  RGWOpType get_type() override { return RGW_OP_LIST_GROUPS; }
};

// 从认证上下文和查询参数建立一次账户列表请求。
int RGWListGroups_IAM::init_processing(optional_yield y)
{
  // 缺少账户时没有可枚举的账户组索引。
  if (const auto& account = s->auth.identity->get_account(); account) {
    account_id = account->id;
  } else {
    return -ERR_METHOD_NOT_ALLOWED;
  }

  // 续页位置与路径筛选分别传给驱动，未指定时均为空。
  marker = s->info.args.get("Marker");
  path_prefix = s->info.args.get("PathPrefix");

  // 使用默认页大小解析可选整数，此处未显式检查正下限。
  int r = s->info.args.get_int("MaxItems", &max_items, max_items);
  // 非整数或超过一千条时在发送报头前拒绝请求。
  if (r < 0 || max_items > 1000) {
    s->err.message = "Invalid value for MaxItems";
    return -EINVAL;
  }

  return 0;
}

// 对账户内的组集合做一次权限判断。
int RGWListGroups_IAM::verify_permission(optional_yield y)
{
  // 资源名留空，路径前缀不作为某个具体组参与鉴权。
  const std::string resource_name = "";
  const rgw::ARN arn{resource_name, "group", account_id, true};
  // 要求允许 ListGroups，不能由单组读取权限替代。
  if (verify_user_permission(this, s, arn, rgw::IAM::iamListGroups, true)) {
    return 0;
  }
  return -EACCES;
}

// 将本页读取、内容刷新和分页收尾放在同一执行阶段。
void RGWListGroups_IAM::execute(optional_yield y)
{
  rgw::sal::GroupList listing;
  // 先用请求标记初始化输出位置，驱动可将它更新为续页标记。
  listing.next_marker = marker;

  // 按账户索引和路径前缀读取一页，返回组记录及下一次起点。
  op_ret = driver->list_account_groups(this, y, account_id,
                                       path_prefix, listing.next_marker,
                                       max_items, listing);
  // 索引缺失按成功处理，此处没有额外清空标记。
  if (op_ret == -ENOENT) {
    op_ret = 0;
  // 其他读取错误留给完成阶段回包，避免提前发送成功报头。
  } else if (op_ret < 0) {
    return;
  }

  // 空页也调用输出函数，确保开始响应并打开数组。
  send_response_data(listing.groups);

  // 若尚未启动响应，先补齐外层节点再执行收尾。
  if (!started_response) {
    started_response = true;
    start_response();
  }
  // 以驱动给出的续页位置关闭本次列表响应。
  end_response(listing.next_marker);
}

// 在输出首批内容前一次性确定 HTTP 状态和传输方式。
void RGWListGroups_IAM::start_response()
{
  // 成功时采用分块传输，错误正文长度由公共逻辑决定。
  const int64_t proposed_content_length =
      op_ret ? NO_CONTENT_LENGTH : CHUNKED_TRANSFER_ENCODING;

  // 将执行结果写回请求状态，再发送状态行和对应格式的报头。
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this, to_mime_type(s->format), proposed_content_length);

  // 错误已由公共逻辑输出，不再打开成功列表节点。
  if (op_ret) {
    return;
  }

  // 数组保持打开，后续分块可直接追加成员。
  dump_start(s); // <?xml block ?>
  s->formatter->open_object_section_in_ns("ListGroupsResponse", RGW_REST_IAM_XMLNS);
  s->formatter->open_object_section("ListGroupsResult");
  s->formatter->open_array_section("Groups");
}

// 在所有组成员之后输出分页信息并结束分块正文。
void RGWListGroups_IAM::end_response(std::string_view next_marker)
{
  s->formatter->close_section(); // Groups

  // 以标记是否为空判定是否截断，空页也可能有后续位置。
  const bool truncated = !next_marker.empty();
  s->formatter->dump_bool("IsTruncated", truncated);
  // 仅在有下一页时序列化续页标记。
  if (truncated) {
    s->formatter->dump_string("Marker", next_marker);
  }

  s->formatter->close_section(); // ListGroupsResult
  s->formatter->close_section(); // ListGroupsResponse
  // 最后一批包含闭合标签，刷新后重置格式化器。
  rgw_flush_formatter_and_reset(s, s->formatter);
}

// 将借用的一批组逐项写入同一个数组。
void RGWListGroups_IAM::send_response_data(std::span<RGWGroupInfo> groups)
{
  // 在遍历前启动响应，避免空批次缺少外层结构。
  if (!started_response) {
    started_response = true;
    start_response();
  }

  // 每个组单独包在成员节点中，保持与单组查询一致的字段。
  for (const auto& info : groups) {
    s->formatter->open_object_section("member");
    dump_iam_group(info, s->formatter);
    s->formatter->close_section(); // member
  }

  // flush after each chunk
  // 此次只刷新已生成内容，保留未闭合的列表层级。
  rgw_flush_formatter(s, s->formatter);
}

// 完成回调不能重复发送执行阶段已经写出的分块响应。
void RGWListGroups_IAM::send_response()
{
  // 只有读取失败等尚未开始输出的路径需要在这里发送报头。
  if (!started_response) { // errored out before execute() wrote anything
    start_response();
  }
}


// AddUserToGroup
// 添加成员时授权对象是组，实际修改的是目标用户的组 ID 集合。
class RGWAddUserToGroup_IAM : public RGWOp {
  // 保留包含两个名称的原表单用于转发。
  bufferlist post_body;
  // 组记录提供资源路径和要插入的 ID。
  RGWGroupInfo group;
  // 操作独占目标用户句柄及其版本状态，与请求者身份分离。
  std::unique_ptr<rgw::sal::User> user;

  // 请求主区域先建立成员关系。
  int forward_to_master(optional_yield y, const rgw::SiteConfig& site);
 public:
  // 保存原始正文，避免从已解析的名称重建表单。
  explicit RGWAddUserToGroup_IAM(const ceph::bufferlist& post_body)
    : post_body(post_body) {}

  // 在同一账户内解析组与用户。
  int init_processing(optional_yield y) override;
  // 检查对该组添加成员的权限。
  int verify_permission(optional_yield y) override;
  // 以用户的最新版本为基础合并成员关系。
  void execute(optional_yield y) override;
  // 返回添加请求的处理结果，不回传用户资料。
  void send_response() override;

  // 跟踪名称表示新增关联。
  const char* name() const override { return "add_user_to_group"; }
  // 记录添加成员的操作类型，供请求框架识别。
  RGWOpType get_type() override { return RGW_OP_ADD_USER_TO_GROUP; }
};

// 验证两端的名称，再依次查找组和用户。
int RGWAddUserToGroup_IAM::init_processing(optional_yield y)
{
  // 使用认证账户限制两个查找，无账户时无法添加成员。
  if (const auto& account = s->auth.identity->get_account(); account) {
    group.account_id = account->id;
  } else {
    return -ERR_METHOD_NOT_ALLOWED;
  }

  // 先验证目标组名，失败原因由校验器填入请求。
  const std::string name = s->info.args.get("GroupName");
  if (!validate_iam_group_name(name, s->err.message)) {
    return -EINVAL;
  }

  // 用户名独立校验，避免拿组名规则解析用户。
  const std::string username = s->info.args.get("UserName");
  if (!validate_iam_user_name(username, s->err.message)) {
    return -EINVAL;
  }

  // look up group by GroupName
  rgw::sal::Attrs attrs_ignored;
  RGWObjVersionTracker objv_ignored;
  // 组只用于鉴权和获取 ID，无需保存其写版本。
  int r = driver->load_group_by_name(this, y, group.account_id, name,
                                     group, attrs_ignored, objv_ignored);
  // 缺组时明确指出 GroupName 不存在。
  if (r == -ENOENT) {
    s->err.message = "No such GroupName in the account";
    return -ERR_NO_SUCH_ENTITY;
  }
  // 其他查组错误原样返回，不能继续用未解析的组添加成员。
  if (r < 0) {
    return r;
  }

  // look up user by UserName
  // 从认证身份取得租户，用于定位账户下的目标用户。
  const std::string& tenant = s->auth.identity->get_tenant();
  // 加载可写用户句柄，后续竞争重试将刷新这个对象。
  r = driver->load_account_user_by_name(this, y, group.account_id,
                                        tenant, username, &user);
  // 用户缺失与组缺失使用相同协议码，但消息指向 UserName。
  if (r == -ENOENT) {
    s->err.message = "No such UserName in the account";
    return -ERR_NO_SUCH_ENTITY;
  }
  return r;
}

// 按目标组检查添加权限，即使后续写入发生在用户侧。
int RGWAddUserToGroup_IAM::verify_permission(optional_yield y)
{
  // 组 ARN 取自已解析的账户和实际路径。
  const std::string resource_name = make_resource_name(group);
  const rgw::ARN arn{resource_name, "group", group.account_id, true};
  // 强制检查添加成员动作，未通过时不进入用户写入。
  if (verify_user_permission(this, s, arn, rgw::IAM::iamAddUserToGroup, true)) {
    return 0;
  }
  return -EACCES;
}

// 转发成员添加表单并保留主区域返回的错误信息。
int RGWAddUserToGroup_IAM::forward_to_master(optional_yield y,
                                             const rgw::SiteConfig& site)
{
  RGWXMLDecoder::XMLParser parser;
  // 解析器不可用时不发起远端修改。
  if (!parser.init()) {
    ldpp_dout(this, 0) << "ERROR: failed to initialize xml parser" << dendl;
    return -EINVAL;
  }

  // 两个名称和协议字段已在原始正文中，移除重复的请求参数。
  s->info.args.remove("GroupName");
  s->info.args.remove("UserName");
  s->info.args.remove("Action");
  s->info.args.remove("Version");

  // 使用请求者的信息转发，目标用户由表单中的名称指定。
  int r = forward_iam_request_to_master(this, site, s->user->get_info(),
                                        post_body, parser, s->info, s->err, y);
  // 远端失败后把错误交给本地执行入口。
  if (r < 0) {
    ldpp_dout(this, 20) << "ERROR: forward_iam_request_to_master failed with error code: " << r << dendl;
    return r;
  }
  return 0;
}

// 在非主区域先转发，再以可重试的用户写入建立关联。
void RGWAddUserToGroup_IAM::execute(optional_yield y)
{
  const rgw::SiteConfig& site = *s->penv.site;
  // 转发出错立即停止，避免单独变更本地用户。
  if (!site.is_meta_master()) {
    op_ret = forward_to_master(y, site);
    if (op_ret) {
      return;
    }
  }

  // 用户写冲突时清除旧版本并重载用户，最多再试十轮。
  op_ret = retry_raced_user_write(this, y, user.get(),
      [this, y] {
        // 每轮都从刷新后的用户重新取快照，供驱动比较组关系变化。
        RGWUserInfo& info = user->get_info();
        RGWUserInfo old_info = info;

        // 已有同一组 ID 时直接成功，不重复写用户或维护索引。
        if (!info.group_ids.insert(group.id).second) {
          return 0; // nothing to do, return success
        }

        // 以更新方式存储已有用户，旧快照让 RADOS 识别需要新增的组成员索引。
        constexpr bool exclusive = false;
        return user->store_user(this, y, exclusive, &old_info);
      });
}

// 成员已存在和本次新增成功共用一种确认响应。
void RGWAddUserToGroup_IAM::send_response()
{
  // 成功只携带本次请求标识，不暴露目标用户的其他组。
  if (!op_ret) {
    dump_start(s); // <?xml block ?>
    Formatter* f = s->formatter;
    Formatter::ObjectSection response{*f, "AddUserToGroupResponse", RGW_REST_IAM_XMLNS};
    Formatter::ObjectSection metadata{*f, "ResponseMetadata"};
    f->dump_string("RequestId", s->trans_id);
    // /ResponseMetadata
    // /AddUserToGroupResponse
  }

  // 将转发或用户写入结果映射为状态并完成回包。
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this);
}


// RemoveUserFromGroup
// 从用户的组集合撤销关联，不删除用户或组实体。
class RGWRemoveUserFromGroup_IAM : public RGWOp {
  // 主区域需要完整的移除成员请求正文。
  bufferlist post_body;
  // 保存目标组的授权信息与待移除的 ID。
  RGWGroupInfo group;
  // 持有待更新用户，版本竞争发生时在此句柄上重载。
  std::unique_ptr<rgw::sal::User> user;

  // 将两个实体的名称一起转交主区域。
  int forward_to_master(optional_yield y, const rgw::SiteConfig& site);
 public:
  // 在工厂返回前保存转发所需的正文副本。
  explicit RGWRemoveUserFromGroup_IAM(const ceph::bufferlist& post_body)
    : post_body(post_body) {}

  // 确认用户和组均在认证账户内存在。
  int init_processing(optional_yield y) override;
  // 验证从该组移除成员的权限。
  int verify_permission(optional_yield y) override;
  // 按用户读版本移除指定组 ID。
  void execute(optional_yield y) override;
  // 仅确认关系变更，不返回被移除的组。
  void send_response() override;

  // 跟踪名称指明解除用户与组的关联。
  const char* name() const override { return "remove_user_from_group"; }
  // 操作类型用于区分移除成员与删除组。
  RGWOpType get_type() override { return RGW_OP_REMOVE_USER_FROM_GROUP; }
};

// 按名称定位两端实体，成员关系是否存在留到写入时判断。
int RGWRemoveUserFromGroup_IAM::init_processing(optional_yield y)
{
  // 没有账户的身份无法在账户内解除成员关系。
  if (const auto& account = s->auth.identity->get_account(); account) {
    group.account_id = account->id;
  } else {
    return -ERR_METHOD_NOT_ALLOWED;
  }

  // 组名不合法时提前返回，避免查询错误的组索引。
  const std::string name = s->info.args.get("GroupName");
  if (!validate_iam_group_name(name, s->err.message)) {
    return -EINVAL;
  }

  // 目标用户名也必须通过 IAM 用户名校验。
  const std::string username = s->info.args.get("UserName");
  if (!validate_iam_user_name(username, s->err.message)) {
    return -EINVAL;
  }

  // look up group by GroupName
  rgw::sal::Attrs attrs_ignored;
  RGWObjVersionTracker objv_ignored;
  // 取得组的稳定标识，移除关系无需修改组本身。
  int r = driver->load_group_by_name(this, y, group.account_id, name,
                                     group, attrs_ignored, objv_ignored);
  // 组实体不存在会报错，不能当作用户已经退组。
  if (r == -ENOENT) {
    s->err.message = "No such GroupName in the account";
    return -ERR_NO_SUCH_ENTITY;
  }
  // 其余存储错误会阻止后续用户查找。
  if (r < 0) {
    return r;
  }

  // look up user by UserName
  // 以认证租户和组所属账户共同定位目标用户。
  const std::string& tenant = s->auth.identity->get_tenant();
  r = driver->load_account_user_by_name(this, y, group.account_id,
                                        tenant, username, &user);
  // 账户中没有该用户时返回带用户名提示的实体缺失错误。
  if (r == -ENOENT) {
    s->err.message = "No such UserName in the account";
    return -ERR_NO_SUCH_ENTITY;
  }
  return r;
}

// 解除关系要求对组拥有移除成员的权限。
int RGWRemoveUserFromGroup_IAM::verify_permission(optional_yield y)
{
  // 将目标组的路径和名称组合为授权资源。
  const std::string resource_name = make_resource_name(group);
  const rgw::ARN arn{resource_name, "group", group.account_id, true};
  // 策略须允许移除动作，查到用户本身不能授予此权限。
  if (verify_user_permission(this, s, arn, rgw::IAM::iamRemoveUserFromGroup, true)) {
    return 0;
  }
  return -EACCES;
}

// 非主区域将移除请求交给主区域先行执行。
int RGWRemoveUserFromGroup_IAM::forward_to_master(optional_yield y,
                                                  const rgw::SiteConfig& site)
{
  RGWXMLDecoder::XMLParser parser;
  // 缺少可用解析器时直接失败，尚未改变成员关系。
  if (!parser.init()) {
    ldpp_dout(this, 0) << "ERROR: failed to initialize xml parser" << dendl;
    return -EINVAL;
  }

  // 从请求参数中去掉正文已有的组名、用户名和协议字段。
  s->info.args.remove("GroupName");
  s->info.args.remove("UserName");
  s->info.args.remove("Action");
  s->info.args.remove("Version");

  // 转发原始表单并等待主区域确认，保留请求上下文中的错误详情。
  int r = forward_iam_request_to_master(this, site, s->user->get_info(),
                                        post_body, parser, s->info, s->err, y);
  // 失败码向上传递，调用方据此跳过本地解除操作。
  if (r < 0) {
    ldpp_dout(this, 20) << "ERROR: forward_iam_request_to_master failed with error code: " << r << dendl;
    return r;
  }
  return 0;
}

// 在目标用户的最新组集合上执行可重复的移除。
void RGWRemoveUserFromGroup_IAM::execute(optional_yield y)
{
  const rgw::SiteConfig& site = *s->penv.site;
  // 主区域未接受移除时不写本地用户。
  if (!site.is_meta_master()) {
    op_ret = forward_to_master(y, site);
    if (op_ret) {
      return;
    }
  }

  // 并发修改后重读用户，重新查找待移除的组 ID。
  op_ret = retry_raced_user_write(this, y, user.get(),
      [this, y] {
        // 在本轮修改前复制用户记录，供后端识别已解除的关联。
        RGWUserInfo& info = user->get_info();
        RGWUserInfo old_info = info;

        // 按稳定 ID 查找成员关系，组改名不改变此键。
        auto id = info.group_ids.find(group.id);
        // 两端存在但已无关联时直接成功，重放无需再次写入。
        if (id == info.group_ids.end()) {
          return 0; // nothing to do, return success
        }
        // 只擦除目标组，保留用户的其他成员关系。
        info.group_ids.erase(id);

        constexpr bool exclusive = false;
        // 更新已有用户，RADOS 根据旧集合差异清理组成员索引。
        return user->store_user(this, y, exclusive, &old_info);
      });
}

// 按最终移除结果返回请求元数据或错误。
void RGWRemoveUserFromGroup_IAM::send_response()
{
  // 即使本轮无需写入，也返回相同的成功确认。
  if (!op_ret) {
    dump_start(s); // <?xml block ?>
    Formatter* f = s->formatter;
    Formatter::ObjectSection response{*f, "RemoveUserFromGroupResponse", RGW_REST_IAM_XMLNS};
    Formatter::ObjectSection metadata{*f, "ResponseMetadata"};
    f->dump_string("RequestId", s->trans_id);
    // /ResponseMetadata
    // /RemoveUserFromGroupResponse
  }

  // 通过公共响应路径发送状态和可能的失败原因。
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this);
}


// ListGroupsForUser
// 从用户记录反查所属组，权限检查也以用户为资源。
class RGWListGroupsForUser_IAM : public RGWOp {
  // 认证账户限定用户名查找和用户 ARN。
  rgw_account_id account_id;
  // 在 RADOS 实现中续页位置是待访问的组 ID。
  std::string marker;
  // 客户端未指定时每页最多列一百组。
  int max_items = 100;
  // 保存目标用户及其成员关系，供授权和列举共用。
  std::unique_ptr<rgw::sal::User> user;

 public:
  // 解析页参数并加载请求指定的用户。
  int init_processing(optional_yield y) override;
  // 校验对该用户列举所属组的权限。
  int verify_permission(optional_yield y) override;
  // 在本地列表有效期间构造整页正文。
  void execute(optional_yield y) override;
  // 输出执行阶段准备好的列表或错误。
  void send_response() override;

  // 跟踪名称指明从用户反查组。
  const char* name() const override { return "list_groups_for_user"; }
  // 独立的操作类型区分按用户和按账户枚举。
  RGWOpType get_type() override { return RGW_OP_LIST_GROUPS_FOR_USER; }
};

// 先确定所属账户，再按用户名称读取成员关系。
int RGWListGroupsForUser_IAM::init_processing(optional_yield y)
{
  // 认证身份没有账户时不能发起账户用户查询。
  if (const auto& account = s->auth.identity->get_account(); account) {
    account_id = account->id;
  } else {
    return -ERR_METHOD_NOT_ALLOWED;
  }

  // 标记指向上一页尚未访问的组，空值表示从头列举。
  marker = s->info.args.get("Marker");

  // 未传页大小时保留默认值，解析失败或大于一千则拒绝。
  int r = s->info.args.get_int("MaxItems", &max_items, max_items);
  if (r < 0 || max_items > 1000) {
    s->err.message = "Invalid value for MaxItems";
    return -EINVAL;
  }

  // 这里需要目标用户名，不能默认取当前请求者。
  const std::string username = s->info.args.get("UserName");
  if (!validate_iam_user_name(username, s->err.message)) {
    return -EINVAL;
  }

  // look up user by UserName
  const std::string& tenant = s->auth.identity->get_tenant();
  // 结合认证租户与账户取得目标用户，供后续拼接用户资源名。
  r = driver->load_account_user_by_name(this, y, account_id,
                                        tenant, username, &user);
  // 用户不存在时返回协议错误，不能以空组列表代替。
  if (r == -ENOENT) {
    s->err.message = "No such UserName in the account";
    return -ERR_NO_SUCH_ENTITY;
  }
  return r;
}

// 针对目标用户执行一次 ListGroupsForUser 策略判定。
int RGWListGroupsForUser_IAM::verify_permission(optional_yield y)
{
  // 使用持久化路径和显示名，资源类型取用户。
  const RGWUserInfo& info = user->get_info();
  const std::string resource_name = string_cat_reserve(info.path, info.display_name);
  const rgw::ARN arn{resource_name, "user", account_id, true};
  // 未获此用户上的列组权限时返回访问拒绝。
  if (verify_user_permission(this, s, arn, rgw::IAM::iamListGroupsForUser, true)) {
    return 0;
  }
  return -EACCES;
}

// 按用户的组关系读取本页并在执行阶段编码结果。
void RGWListGroupsForUser_IAM::execute(optional_yield y)
{
  rgw::sal::GroupList listing;
  // 用传入位置初始化续页字段，读取时另行传入原始标记。
  listing.next_marker = marker;

  // RADOS 从不小于标记的组 ID 开始，跳过已经找不到的组。
  op_ret = user->list_groups(this, y, marker, max_items, listing);
  // 列表缺失按成功处理，与初始化时用户缺失的处理不同。
  if (op_ret == -ENOENT) {
    op_ret = 0;
  // 其他错误在创建结果节点之前退出。
  } else if (op_ret < 0) {
    return;
  }

  // 读取完成后才开始构造包含成员关系的响应。
  dump_start(s); // <?xml block ?>
  Formatter* f = s->formatter;
  Formatter::ObjectSection response{*f, "ListGroupsForUserResponse", RGW_REST_IAM_XMLNS};
  {
    Formatter::ObjectSection result{*f, "ListGroupsForUserResult"};
    {
      Formatter::ArraySection groups{*f, "Groups"};
      // 将实际读取到的每个组编码为独立成员。
      for (const auto& info : listing.groups) {
        Formatter::ObjectSection result{*f, "member"};
        dump_iam_group(info, s->formatter);
      } // /member
    } // /Groups
    // 由下一组的位置判断是否还需续页。
    const bool truncated = !listing.next_marker.empty();
    f->dump_bool("IsTruncated", truncated);
    // 截断时返回驱动提供的起点，客户端下次按此继续。
    if (truncated) {
      f->dump_string("Marker", listing.next_marker);
    }
  } // /ListGroupsForUserResult
  // 将事务标识作为整次查询的元数据返回。
  Formatter::ObjectSection metadata{*f, "ResponseMetadata"};
  f->dump_string("RequestId", s->trans_id);
  // /ResponseMetadata
  // /ListGroupsForUserResponse
}

// 完成时发送状态并刷新此前准备的正文，读取失败则输出错误。
void RGWListGroupsForUser_IAM::send_response()
{
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this);
}


// PutGroupPolicy
// 内联策略按名称保存在组属性中，同名写入替换原文。
class RGWPutGroupPolicy_IAM : public RGWOp {
  // 为多区域转发保留含完整策略文档的表单。
  bufferlist post_body;
  // 组内的策略名用作映射键。
  std::string policy_name;
  // 保存请求中的文档原文，解析通过后按原文写入。
  std::string policy_document;
  // 目标组的路径用于鉴权，ID 用于冲突后重读。
  RGWGroupInfo info;
  // 属性快照同时保留其他策略和无关字段。
  rgw::sal::Attrs attrs;
  // 读版本约束整组属性的回写。
  RGWObjVersionTracker objv;

  // 在本地解析策略内容之前先转发写请求。
  int forward_to_master(optional_yield y, const rgw::SiteConfig& site);
 public:
  // 持有原始正文，避免转发时重新编码策略文本。
  explicit RGWPutGroupPolicy_IAM(const ceph::bufferlist& post_body)
    : post_body(post_body) {}

  // 验证必填字段并加载待更新的组。
  int init_processing(optional_yield y) override;
  // 按组资源检查写内联策略的权限。
  int verify_permission(optional_yield y) override;
  // 校验策略语义并将文档合入最新属性。
  void execute(optional_yield y) override;
  // 成功只确认写入，不回显策略内容。
  void send_response() override;

  // 跟踪名称标识内联文档写入。
  const char* name() const override { return "put_group_policy"; }
  // 用写策略类型区分托管策略关联操作。
  RGWOpType get_type() override { return RGW_OP_PUT_GROUP_POLICY; }
};

// 在鉴权之前检查字段并取得组快照，策略解析留到执行阶段。
int RGWPutGroupPolicy_IAM::init_processing(optional_yield y)
{
  // 未绑定账户的身份不能给账户组写策略。
  if (const auto& account = s->auth.identity->get_account(); account) {
    info.account_id = account->id;
  } else {
    return -ERR_METHOD_NOT_ALLOWED;
  }

  // 校验组名以确定要访问的组索引键。
  const std::string name = s->info.args.get("GroupName");
  if (!validate_iam_group_name(name, s->err.message)) {
    return -EINVAL;
  }

  // 策略名称必须能作为该组内的有效策略键。
  policy_name = s->info.args.get("PolicyName");
  if (!validate_iam_policy_name(policy_name, s->err.message)) {
    return -EINVAL;
  }

  // 此处只要求文档非空，缺失与后续解析失败对应不同错误。
  policy_document = s->info.args.get("PolicyDocument");
  if (policy_document.empty()) {
    s->err.message = "Missing required element PolicyDocument";
    return -EINVAL;
  }

  // look up group by GroupName
  // 加载组及现有属性，写入时需要保留其他内联策略。
  int r = driver->load_group_by_name(this, y, info.account_id, name,
                                     info, attrs, objv);
  // 仅允许给已存在的组添加策略，缺组映射为实体不存在。
  if (r == -ENOENT) {
    s->err.message = "No such GroupName in the account";
    return -ERR_NO_SUCH_ENTITY;
  }
  return r;
}

// 检查请求者能否向目标组写入内联文档。
int RGWPutGroupPolicy_IAM::verify_permission(optional_yield y)
{
  // 资源取组的完整路径，策略名仅用于组内查找。
  const std::string resource_name = make_resource_name(info);
  const rgw::ARN arn{resource_name, "group", info.account_id, true};
  // 必须允许写策略动作，未获授权时不会解析或保存文档。
  if (verify_user_permission(this, s, arn, rgw::IAM::iamPutGroupPolicy, true)) {
    return 0;
  }
  return -EACCES;
}

// 向主区域提交整份内联策略表单。
int RGWPutGroupPolicy_IAM::forward_to_master(optional_yield y,
                                                const rgw::SiteConfig& site)
{
  RGWXMLDecoder::XMLParser parser;
  // 无法准备回包解析器时终止转发。
  if (!parser.init()) {
    ldpp_dout(this, 0) << "ERROR: failed to initialize xml parser" << dendl;
    return -EINVAL;
  }

  // 已保留原正文，移除参数副本以免重复携带策略文本。
  s->info.args.remove("GroupName");
  s->info.args.remove("PolicyName");
  s->info.args.remove("PolicyDocument");
  s->info.args.remove("Action");
  s->info.args.remove("Version");

  // 转发时沿用请求用户信息和错误状态，等待主区域响应。
  int r = forward_iam_request_to_master(this, site, s->user->get_info(),
                                        post_body, parser, s->info, s->err, y);
  // 远端拒绝会直接阻止本地策略写入。
  if (r < 0) {
    ldpp_dout(this, 20) << "ERROR: forward_iam_request_to_master failed with error code: " << r << dendl;
    return r;
  }
  return 0;
}

// 先验证文档，再以组版本为条件更新内联策略表。
void RGWPutGroupPolicy_IAM::execute(optional_yield y)
{
  const rgw::SiteConfig& site = *s->penv.site;
  // 非主区域先转发，后续本地失败不会在此撤销主区域写入。
  if (!site.is_meta_master()) {
    op_ret = forward_to_master(y, site);
    if (op_ret) {
      return;
    }
  }

  try {
    // validate the document
    // 构造临时策略做解析校验，是否拒绝无效主体取决于当前配置。
    const rgw::IAM::Policy p(
      s->cct, nullptr, policy_document,
      s->cct->_conf.get_val<bool>("rgw_policy_reject_invalid_principals"));
  // 解析异常中的具体原因随文档格式错误返回，不进入写重试。
  } catch (rgw::IAM::PolicyParseException& e) {
    s->err.message = std::move(e.msg);
    op_ret = -ERR_MALFORMED_DOC;
    return;
  }

  // 写入竞争时重读组并重新合并，避免覆盖并发新增的策略。
  op_ret = retry_raced_group_write(this, y, driver, info, attrs, objv,
      [this, y] {
        std::map<std::string, std::string> policies;
        // 没有内联属性时从空表开始，否则先恢复整个名称到文档的映射。
        if (auto p = attrs.find(RGW_ATTR_IAM_POLICY); p != attrs.end()) try {
          decode(policies, p->second);
        // 已存属性损坏属于读取错误，不能用新文档覆盖无法恢复的旧表。
        } catch (const buffer::error& err) {
          ldpp_dout(this, 0) << "ERROR: failed to decode group policies" << dendl;
          return -EIO;
        }

        // 先按名称替换或插入，再统计不同策略的数量。
        policies[policy_name] = policy_document;

        // 每组最多一百份内联策略，满额后仍允许覆盖已有名称。
        constexpr size_t GROUP_POLICIES_MAX_NUM = 100;
        if (policies.size() > GROUP_POLICIES_MAX_NUM) {
          // 超限时只修改了本轮局部映射，尚未回写组属性。
          s->err.message = fmt::format("Group policy limit {} exceeded",
                                       GROUP_POLICIES_MAX_NUM);
          return -ERR_LIMIT_EXCEEDED;
        }

        bufferlist bl;
        // 编码更新后的完整映射，仅替换内联策略属性。
        encode(policies, bl);
        attrs[RGW_ATTR_IAM_POLICY] = std::move(bl);

        constexpr bool exclusive = false;
        // 组名等元数据未改，沿用同一组信息并以当前版本更新属性。
        return driver->store_group(this, y, info, attrs, objv, exclusive, &info);
      });
}

// 策略写入结果由完成回调转为协议响应。
void RGWPutGroupPolicy_IAM::send_response()
{
  // 成功确认只返回请求标识，策略原文需另行查询。
  if (!op_ret) {
    dump_start(s); // <?xml block ?>
    Formatter* f = s->formatter;
    Formatter::ObjectSection response{*f, "PutGroupPolicyResponse", RGW_REST_IAM_XMLNS};
    Formatter::ObjectSection metadata{*f, "ResponseMetadata"};
    f->dump_string("RequestId", s->trans_id);
    // /ResponseMetadata
    // /PutGroupPolicyResponse
  }

  // 统一发送解析失败、数量超限或存储结果对应的状态和正文。
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this);
}


// GetGroupPolicy
// 通过组名和内联策略名读取一份策略文档。
class RGWGetGroupPolicy_IAM : public RGWOp {
  // 待查询的策略名也是响应中回显的名称。
  std::string policy_name;
  // 组记录提供授权资源和结果中的组名。
  RGWGroupInfo info;
  // 持有查组时取得的属性，授权通过后再解码文档。
  rgw::sal::Attrs attrs;

 public:
  // 校验两个名称并取得组属性。
  int init_processing(optional_yield y) override;
  // 检查读取目标组内联文档的权限。
  int verify_permission(optional_yield y) override;
  // 查找指定键并在映射销毁前输出文档。
  void execute(optional_yield y) override;
  // 完成协议状态和响应正文的发送。
  void send_response() override;

  // 跟踪名称标明单份内联策略读取。
  const char* name() const override { return "get_group_policy"; }
  // 请求类型区分读取文档与列举名称。
  RGWOpType get_type() override { return RGW_OP_GET_GROUP_POLICY; }
};

// 先查组，组内策略是否存在要等授权后才检查。
int RGWGetGroupPolicy_IAM::init_processing(optional_yield y)
{
  // 使用认证账户限定组名，缺少账户时拒绝读取。
  if (const auto& account = s->auth.identity->get_account(); account) {
    info.account_id = account->id;
  } else {
    return -ERR_METHOD_NOT_ALLOWED;
  }

  // 组名校验失败时不访问存储。
  const std::string name = s->info.args.get("GroupName");
  if (!validate_iam_group_name(name, s->err.message)) {
    return -EINVAL;
  }

  // 对策略名应用与写入时相同的命名约束。
  policy_name = s->info.args.get("PolicyName");
  if (!validate_iam_policy_name(policy_name, s->err.message)) {
    return -EINVAL;
  }

  // look up group by GroupName
  RGWObjVersionTracker objv_ignored;
  // 读取属性但不保留写版本，后续只查询这份快照。
  int r = driver->load_group_by_name(this, y, info.account_id, name,
                                     info, attrs, objv_ignored);
  // 先报告所属组不存在，区别于后续找不到策略名。
  if (r == -ENOENT) {
    s->err.message = "No such GroupName in the account";
    return -ERR_NO_SUCH_ENTITY;
  }
  return r;
}

// 读取策略原文需要目标组的 GetGroupPolicy 权限。
int RGWGetGroupPolicy_IAM::verify_permission(optional_yield y)
{
  // 从组记录恢复含路径的授权资源名。
  const std::string resource_name = make_resource_name(info);
  const rgw::ARN arn{resource_name, "group", info.account_id, true};
  // 强制执行读取文档的策略检查，拒绝时不展开属性。
  if (verify_user_permission(this, s, arn, rgw::IAM::iamGetGroupPolicy, true)) {
    return 0;
  }
  return -EACCES;
}

// 在组内联属性中精确查找策略名并编码原文。
void RGWGetGroupPolicy_IAM::execute(optional_yield y)
{
  std::map<std::string, std::string> policies;
  // 未设置该属性相当于没有内联策略，有值时先解码映射。
  if (auto p = attrs.find(RGW_ATTR_IAM_POLICY); p != attrs.end()) try {
    decode(policies, p->second);
  // 解码错误立即终止，避免把损坏的映射误报成策略缺失。
  } catch (const buffer::error& err) {
    ldpp_dout(this, 0) << "ERROR: failed to decode group policies" << dendl;
    op_ret = -EIO;
    return;
  }

  // 查找限定在该组内，不会转向托管策略目录。
  auto policy = policies.find(policy_name);
  // 缺少指定键时在错误消息中明确指出策略名不存在。
  if (policy == policies.end()) {
    s->err.message = "No such PolicyName on the group";
    op_ret = -ERR_NO_SUCH_ENTITY;
    return;
  }

  // 找到文档后才打开成功响应。
  dump_start(s); // <?xml block ?>
  Formatter* f = s->formatter;
  Formatter::ObjectSection response{*f, "GetGroupPolicyResponse", RGW_REST_IAM_XMLNS};
  {
    Formatter::ObjectSection result{*f, "GetGroupPolicyResult"};
    // 将组名、策略名和存储的文档原文一起写入结果。
    encode_json("GroupName", info.name, f);
    encode_json("PolicyName", policy_name, f);
    encode_json("PolicyDocument", policy->second, f);
    // /GetGroupPolicyResult
  }
  // 事务标识位于结果之外，便于关联本次读取。
  Formatter::ObjectSection metadata{*f, "ResponseMetadata"};
  f->dump_string("RequestId", s->trans_id);
  // /ResponseMetadata
  // /GetGroupPolicyResponse
}

// 用查找结果完成回包，缺失和属性损坏分别保留各自的错误码。
void RGWGetGroupPolicy_IAM::send_response()
{
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this);
}


// DeleteGroupPolicy
// 删除组内按名称保存的策略，不改动托管策略 ARN 集合。
class RGWDeleteGroupPolicy_IAM : public RGWOp {
  // 保留原始删除请求以便在主区域执行。
  bufferlist post_body;
  // 删除键取 PolicyName，不能用策略 ARN 替代。
  std::string policy_name;
  // 用目标组的稳定 ID 重读发生竞争的记录。
  RGWGroupInfo info;
  // 读取后仅改动内联策略所在的属性。
  rgw::sal::Attrs attrs;
  // 以组版本保护整张策略表的读改写。
  RGWObjVersionTracker objv;

  // 先向主区域确认指定名称的删除结果。
  int forward_to_master(optional_yield y, const rgw::SiteConfig& site);
 public:
  // 保存正文供执行时转发，参数校验另从请求上下文取值。
  explicit RGWDeleteGroupPolicy_IAM(const ceph::bufferlist& post_body)
    : post_body(post_body) {}

  // 校验名称并取得组记录、属性和版本。
  int init_processing(optional_yield y) override;
  // 依据删除内联策略的动作鉴权。
  int verify_permission(optional_yield y) override;
  // 从最新映射中移除指定键并回写。
  void execute(optional_yield y) override;
  // 按内联策略删除协议确认结果。
  void send_response() override;

  // 此处跟踪名沿用解除托管策略的名称，实际动作见下方权限检查。
  const char* name() const override { return "detach_group_policy"; }
  // 请求类型也返回解除关联的枚举，工厂仍按删除内联策略分派。
  RGWOpType get_type() override { return RGW_OP_DETACH_GROUP_POLICY; }
};

// 确认目标组存在，策略键留到版本重试回调中查找。
int RGWDeleteGroupPolicy_IAM::init_processing(optional_yield y)
{
  // 限定在已认证账户内删除，无账户时返回方法不允许。
  if (const auto& account = s->auth.identity->get_account(); account) {
    info.account_id = account->id;
  } else {
    return -ERR_METHOD_NOT_ALLOWED;
  }

  // 组名决定查找范围，非法名称不进入存储层。
  const std::string name = s->info.args.get("GroupName");
  if (!validate_iam_group_name(name, s->err.message)) {
    return -EINVAL;
  }

  // 对待删除的内联策略键做必填和命名校验。
  policy_name = s->info.args.get("PolicyName");
  if (!validate_iam_policy_name(policy_name, s->err.message)) {
    return -EINVAL;
  }

  // look up group by GroupName
  // 取得整组属性和匹配的读版本，以便保留其他策略。
  int r = driver->load_group_by_name(this, y, info.account_id, name,
                                     info, attrs, objv);
  // 初始化时组缺失会直接报错，此时还未向主区域转发。
  if (r == -ENOENT) {
    s->err.message = "No such GroupName in the account";
    return -ERR_NO_SUCH_ENTITY;
  }
  return r;
}

// 权限动作以删除内联策略为准。
int RGWDeleteGroupPolicy_IAM::verify_permission(optional_yield y)
{
  // 使用组的真实路径构造 ARN，策略名不拼入资源。
  const std::string resource_name = make_resource_name(info);
  const rgw::ARN arn{resource_name, "group", info.account_id, true};
  // 仅在策略允许 DeleteGroupPolicy 时通过该检查。
  if (verify_user_permission(this, s, arn, rgw::IAM::iamDeleteGroupPolicy, true)) {
    return 0;
  }
  return -EACCES;
}

// 将按名称删除的请求提交到元数据主区域。
int RGWDeleteGroupPolicy_IAM::forward_to_master(optional_yield y,
                                                const rgw::SiteConfig& site)
{
  RGWXMLDecoder::XMLParser parser;
  // 在改动请求参数之前确认可以解析远端响应。
  if (!parser.init()) {
    ldpp_dout(this, 0) << "ERROR: failed to initialize xml parser" << dendl;
    return -EINVAL;
  }

  // 组名、策略名和协议字段由保留的表单携带。
  s->info.args.remove("GroupName");
  s->info.args.remove("PolicyName");
  s->info.args.remove("Action");
  s->info.args.remove("Version");

  // 等待主区域删除结果，并将远端协议错误带回当前请求。
  int r = forward_iam_request_to_master(this, site, s->user->get_info(),
                                        post_body, parser, s->info, s->err, y);
  // 转发失败时不在本地单独删除策略。
  if (r < 0) {
    ldpp_dout(this, 20) << "ERROR: forward_iam_request_to_master failed with error code: " << r << dendl;
    return r;
  }
  return 0;
}

// 删除指定名称，按当前区域解释策略已经缺失的情况。
void RGWDeleteGroupPolicy_IAM::execute(optional_yield y)
{
  const rgw::SiteConfig& site = *s->penv.site;
  // 非主区域只有在转发成功后才修改本地映射。
  if (!site.is_meta_master()) {
    op_ret = forward_to_master(y, site);
    if (op_ret) {
      return;
    }
  }

  // 每轮冲突重试都从最新组属性恢复映射并重查目标键。
  op_ret = retry_raced_group_write(this, y, driver, info, attrs, objv,
      [this, y, &site] {
        std::map<std::string, std::string> policies;
        // 没有内联属性时映射保持为空，交给下方缺失分支处理。
        if (auto it = attrs.find(RGW_ATTR_IAM_POLICY); it != attrs.end()) try {
          decode(policies, it->second);
        // 解码失败返回存储错误，不能据此认定目标已删除。
        } catch (buffer::error& err) {
          ldpp_dout(this, 0) << "ERROR: failed to decode user policies" << dendl;
          return -EIO;
        }

        // 在当前版本查找策略名，可能已被并发请求移除。
        auto i = policies.find(policy_name);
        if (i == policies.end()) {
          // 主区域已删除成功时允许本地缺少此键。
          if (!site.is_meta_master()) {
            return 0; // delete succeeded on the master
          }
          // 主区域自己找不到策略名时仍返回实体不存在。
          return -ERR_NO_SUCH_ENTITY;
        }
        // 只删除命中的内联文档，其他名称继续保留。
        policies.erase(i);

        bufferlist bl;
        // 即使删除了最后一项也编码空表并保留属性键。
        encode(policies, bl);
        attrs[RGW_ATTR_IAM_POLICY] = std::move(bl);

        constexpr bool exclusive = false;
        // 以当前组版本写入新映射，组的身份和名称没有改变。
        return driver->store_group(this, y, info, attrs, objv, exclusive, &info);
      });
}

// 返回删除内联策略对应的响应节点。
void RGWDeleteGroupPolicy_IAM::send_response()
{
  // 删除成功后只确认请求，不再返回策略文档。
  if (!op_ret) {
    dump_start(s); // <?xml block ?>
    Formatter* f = s->formatter;
    Formatter::ObjectSection response{*f, "DeleteGroupPolicyResponse", RGW_REST_IAM_XMLNS};
    Formatter::ObjectSection metadata{*f, "ResponseMetadata"};
    f->dump_string("RequestId", s->trans_id);
    // /ResponseMetadata
    // /DeleteGroupPolicyResponse
  }

  // 将本地删除或转发的最终状态交给公共回包流程。
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this);
}


// ListGroupPolicies
// 以内联策略名的排序顺序分页，不读取托管策略列表。
class RGWListGroupPolicies_IAM : public RGWOp {
  // 此只读工厂未传入正文，列举过程也不使用该字段。
  bufferlist post_body;
  // 续页标记是下一页应包含的首个策略名。
  std::string marker;
  // 默认一百项，迭代时递减为本页剩余名额。
  int max_items = 100;
  // 组信息用来构造列举权限所针对的资源。
  RGWGroupInfo info;
  // 从查组快照提取名称到内联文档的映射。
  rgw::sal::Attrs attrs;

 public:
  // 解析账户、组和分页边界。
  int init_processing(optional_yield y) override;
  // 验证是否允许列出组内的策略名。
  int verify_permission(optional_yield y) override;
  // 依序输出名称并记录首个未输出的键。
  void execute(optional_yield y) override;
  // 根据解码状态完成本次响应。
  void send_response() override;

  // 跟踪名称标明只列内联策略。
  const char* name() const override { return "list_group_policies"; }
  // 与列举已关联托管策略使用不同的操作类型。
  RGWOpType get_type() override { return RGW_OP_LIST_GROUP_POLICIES; }
};

// 在读取组属性前确定策略名称页的输入范围。
int RGWListGroupPolicies_IAM::init_processing(optional_yield y)
{
  // 没有认证账户时拒绝枚举账户组的策略。
  if (const auto& account = s->auth.identity->get_account(); account) {
    info.account_id = account->id;
  } else {
    return -ERR_METHOD_NOT_ALLOWED;
  }

  // 校验组名，避免用缺失或非法名称访问组索引。
  const std::string name = s->info.args.get("GroupName");
  if (!validate_iam_group_name(name, s->err.message)) {
    return -EINVAL;
  }

  // 保留客户端给出的名称边界，执行时按字典序定位。
  marker = s->info.args.get("Marker");

  // 页大小按整数解析，未指定则保留默认的一百项。
  int r = s->info.args.get_int("MaxItems", &max_items, max_items);
  // 显式上限为一千，非正值未在该判断中排除。
  if (r < 0 || max_items > 1000) {
    s->err.message = "Invalid value for MaxItems";
    return -EINVAL;
  }

  // look up group by GroupName
  RGWObjVersionTracker objv_ignored;
  // 只保留组信息和属性，列举不需要回写版本。
  r = driver->load_group_by_name(this, y, info.account_id, name,
                                 info, attrs, objv_ignored);
  // 组缺失是协议错误，组存在但没有策略则可以返回空页。
  if (r == -ENOENT) {
    s->err.message = "No such GroupName in the account";
    return -ERR_NO_SUCH_ENTITY;
  }
  return r;
}

// 在输出名称前检查目标组上的列表权限。
int RGWListGroupPolicies_IAM::verify_permission(optional_yield y)
{
  // 以组记录构造授权 ARN，分页标记不影响资源范围。
  const std::string resource_name = make_resource_name(info);
  const rgw::ARN arn{resource_name, "group", info.account_id, true};
  // 策略必须允许列出内联策略名，读取单份文档是另一动作。
  if (verify_user_permission(this, s, arn, rgw::IAM::iamListGroupPolicies, true)) {
    return 0;
  }
  return -EACCES;
}

// 从组属性恢复有序映射并按策略名称分页。
void RGWListGroupPolicies_IAM::execute(optional_yield y)
{
  std::map<std::string, std::string> policies;
  // 未设置内联属性时保留空表，存在时解码整张表。
  if (auto p = attrs.find(RGW_ATTR_IAM_POLICY); p != attrs.end()) try {
    decode(policies, p->second);
  } catch (const buffer::error& err) {
    ldpp_dout(this, 0) << "ERROR: failed to decode user policies" << dendl;
    // 此处只记录解码失败，控制流仍会继续构造列表，回包状态保留错误。
    op_ret = -EIO;
  }

  dump_start(s); // <?xml block ?>
  Formatter* f = s->formatter;
  Formatter::ObjectSection response{*f, "ListGroupPoliciesResponse", RGW_REST_IAM_XMLNS};
  {
    Formatter::ObjectSection result{*f, "ListGroupPoliciesResult"};
    // 从首个不小于标记的名称开始，因此能包含上一页留下的首个未发项。
    auto policy = policies.lower_bound(marker);
    {
      Formatter::ArraySection names{*f, "PolicyNames"};
      // 每输出一个键消耗一个名额，迭代到末尾或名额用完即停止。
      for (; policy != policies.end() && max_items > 0; ++policy, --max_items) {
        // 列表只返回名称，不包含对应策略正文。
        encode_json("member", policy->first, f);
      }
    } // /PolicyNames
    // 迭代器仍指向有效键表示还有未返回的策略。
    const bool is_truncated = (policy != policies.end());
    encode_json("IsTruncated", is_truncated, f);
    // 截断时使用当前未输出的名称作为下一页起点。
    if (is_truncated) {
      encode_json("Marker", policy->first, f);
    }
  } // /ListUserPoliciesResult
  // 请求标识属于整页响应，与策略名称数组分开。
  Formatter::ObjectSection metadata{*f, "ResponseMetadata"};
  f->dump_string("RequestId", s->trans_id);
  // /ResponseMetadata
  // /ListGroupPoliciesResponse
}

// 完成时按 op_ret 设置状态，即使已构造列表也可能报告解码错误。
void RGWListGroupPolicies_IAM::send_response()
{
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this);
}


// AttachGroupPolicy
// 将已识别的托管策略按 ARN 加入组属性。
class RGWAttachGroupPolicy_IAM : public RGWOp {
  // 保存原始关联请求供主区域处理。
  bufferlist post_body;
  // 请求中的完整 ARN 同时用于策略查找和集合去重。
  std::string policy_arn;
  // 目标组提供权限检查所需的路径与账户。
  RGWGroupInfo info;
  // 更新托管属性时保留内联文档等其余属性。
  rgw::sal::Attrs attrs;
  // 读版本用于检测其他请求对同组的修改。
  RGWObjVersionTracker objv;

  // 在本地更新前向主区域提交关联请求。
  int forward_to_master(optional_yield y, const rgw::SiteConfig& site);
 public:
  // 持有原始表单，供非主区域转发时使用。
  explicit RGWAttachGroupPolicy_IAM(const ceph::bufferlist& post_body)
    : post_body(post_body) {}

  // 检查输入长度并加载组及其属性。
  int init_processing(optional_yield y) override;
  // 检查是否允许为该组关联托管策略。
  int verify_permission(optional_yield y) override;
  // 解析受支持的策略并向集合添加引用。
  void execute(optional_yield y) override;
  // 返回关联结果，不输出托管文档。
  void send_response() override;

  // 跟踪名称对应托管策略挂接。
  const char* name() const override { return "attach_group_policy"; }
  // 操作类型记录建立关联的方向。
  RGWOpType get_type() override { return RGW_OP_ATTACH_GROUP_POLICY; }
};

// 参数阶段只检查 ARN 非空和长度，能否识别留到执行阶段判断。
int RGWAttachGroupPolicy_IAM::init_processing(optional_yield y)
{
  // 由认证身份确定组所在账户，缺少账户时拒绝关联。
  if (const auto& account = s->auth.identity->get_account(); account) {
    info.account_id = account->id;
  } else {
    return -ERR_METHOD_NOT_ALLOWED;
  }

  // 对目标组名执行账户组的命名校验。
  const std::string name = s->info.args.get("GroupName");
  if (!validate_iam_group_name(name, s->err.message)) {
    return -EINVAL;
  }

  // 读取完整策略标识，长度必须在二十至二千零四十八字节之间。
  policy_arn = s->info.args.get("PolicyArn");
  if (!validate_iam_policy_arn(policy_arn, s->err.message)) {
    return -EINVAL;
  }

  // look up group by GroupName
  // 加载现有策略属性和版本，供授权后的集合更新使用。
  int r = driver->load_group_by_name(this, y, info.account_id, name,
                                     info, attrs, objv);
  // 找不到组时指明缺失的是 GroupName，尚未查找策略。
  if (r == -ENOENT) {
    s->err.message = "No such GroupName in the account";
    return -ERR_NO_SUCH_ENTITY;
  }
  return r;
}

// 以目标组为资源检查挂接托管策略的权限。
int RGWAttachGroupPolicy_IAM::verify_permission(optional_yield y)
{
  // 资源名来自组路径和名称，待关联的 ARN 是操作参数。
  const std::string resource_name = make_resource_name(info);
  const rgw::ARN arn{resource_name, "group", info.account_id, true};
  // 未获得关联权限时返回拒绝，不执行托管策略解析。
  if (verify_user_permission(this, s, arn, rgw::IAM::iamAttachGroupPolicy, true)) {
    return 0;
  }
  return -EACCES;
}

// 转发原始关联请求并检查主区域响应。
int RGWAttachGroupPolicy_IAM::forward_to_master(optional_yield y,
                                                const rgw::SiteConfig& site)
{
  RGWXMLDecoder::XMLParser parser;
  // 初始化失败时无法解析确认结果，提前退出。
  if (!parser.init()) {
    ldpp_dout(this, 0) << "ERROR: failed to initialize xml parser" << dendl;
    return -EINVAL;
  }

  // 移除表单字段副本，保留正文中的组名和完整 ARN。
  s->info.args.remove("GroupName");
  s->info.args.remove("PolicyArn");
  s->info.args.remove("Action");
  s->info.args.remove("Version");

  // 转发时由共享逻辑处理主区域的 HTTP 状态与 XML 正文。
  int r = forward_iam_request_to_master(this, site, s->user->get_info(),
                                        post_body, parser, s->info, s->err, y);
  // 返回远端错误，执行阶段据此停止本地关联。
  if (r < 0) {
    ldpp_dout(this, 20) << "ERROR: forward_iam_request_to_master failed with error code: " << r << dendl;
    return r;
  }
  return 0;
}

// 确认托管策略可用后，只把 ARN 写入组。
void RGWAttachGroupPolicy_IAM::execute(optional_yield y)
{
  const rgw::SiteConfig& site = *s->penv.site;
  // 非主区域先等待主区域处理，失败则不进入本地校验。
  if (!site.is_meta_master()) {
    op_ret = forward_to_master(y, site);
    if (op_ret) {
      return;
    }
  }

  // validate the policy arn
  try {
    // 通过本地托管策略查找确认该引用可解析。
    const auto p = rgw::IAM::get_managed_policy(s->cct, policy_arn);
    // 未识别的 ARN 返回实体不存在，与组缺失使用不同错误消息。
    if (!p) {
      op_ret = -ERR_NO_SUCH_ENTITY;
      s->err.message = "The requested PolicyArn is not recognized";
      return;
    }
  // 查到策略但文档解析异常时按格式错误回包。
  } catch (const rgw::IAM::PolicyParseException& e) {
    ldpp_dout(this, 5) << "failed to parse policy: " << e.what() << dendl;
    s->err.message = e.what();
    op_ret = -ERR_MALFORMED_DOC;
    return;
  }

  // 仅在组写冲突时重新读取并合并引用，重试不重复转发。
  op_ret = retry_raced_group_write(this, y, driver, info, attrs, objv,
      [this, y] {
        rgw::IAM::ManagedPolicies policies;
        // 还没有托管策略属性时从空集合开始，否则恢复已有引用。
        if (auto it = attrs.find(RGW_ATTR_MANAGED_POLICY); it != attrs.end()) try {
          decode(policies, it->second);
        // 无法解码时不覆盖原集合，将存储错误交给外层。
        } catch (buffer::error& err) {
          ldpp_dout(this, 0) << "ERROR: failed to decode user policies" << dendl;
          return -EIO;
        }

        // 已包含同一 ARN 时视为成功，跳过重复编码和写入。
        if (!policies.arns.insert(policy_arn).second) {
          return 0; // nothing to do, return success
        }

        bufferlist bl;
        // 将合并后的全部引用编码到托管策略属性。
        encode(policies, bl);
        attrs[RGW_ATTR_MANAGED_POLICY] = std::move(bl);

        constexpr bool exclusive = false;
        // 按组版本更新已有记录，组本身的名称和 ID 不变。
        return driver->store_group(this, y, info, attrs, objv, exclusive, &info);
      });
}

// 返回关联确认，重复关联和首次写入共用成功结果。
void RGWAttachGroupPolicy_IAM::send_response()
{
  // 只在执行成功时生成带请求标识的关联响应。
  if (!op_ret) {
    dump_start(s); // <?xml block ?>
    Formatter* f = s->formatter;
    Formatter::ObjectSection response{*f, "AttachGroupPolicyResponse", RGW_REST_IAM_XMLNS};
    Formatter::ObjectSection metadata{*f, "ResponseMetadata"};
    f->dump_string("RequestId", s->trans_id);
    // /ResponseMetadata
    // /AttachGroupPolicyResponse
  }

  // 将策略查找、解析或写入的结果映射到最终 HTTP 响应。
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this);
}


// DetachGroupPolicy
// 解除组与指定 ARN 的关联，不删除托管策略本身。
class RGWDetachGroupPolicy_IAM : public RGWOp {
  // 转发正文保留原始策略标识和组名。
  bufferlist post_body;
  // 按完整 ARN 在组内匹配要移除的引用。
  std::string policy_arn;
  // 组的账户与路径决定解除关联所需的权限。
  RGWGroupInfo info;
  // 属性中保留待修改的托管策略集合。
  rgw::sal::Attrs attrs;
  // 写入时以加载集合时的组版本为条件。
  RGWObjVersionTracker objv;

  // 请求主区域先解除关联，再处理本地副本。
  int forward_to_master(optional_yield y, const rgw::SiteConfig& site);
 public:
  // 接收并保存分派器传来的解除关联表单。
  explicit RGWDetachGroupPolicy_IAM(const ceph::bufferlist& post_body)
    : post_body(post_body) {}

  // 验证组名和 ARN 后加载目标组。
  int init_processing(optional_yield y) override;
  // 检查移除托管策略引用的权限。
  int verify_permission(optional_yield y) override;
  // 以最新组属性为基础删除匹配的 ARN。
  void execute(optional_yield y) override;
  // 根据最终结果确认解除操作。
  void send_response() override;

  // 跟踪名称对应解除托管策略关联。
  const char* name() const override { return "detach_group_policy"; }
  // 以解除关联枚举记录请求类型。
  RGWOpType get_type() override { return RGW_OP_DETACH_GROUP_POLICY; }
};

// 按账户加载要解除策略关联的组，无需预先解析策略文档。
int RGWDetachGroupPolicy_IAM::init_processing(optional_yield y)
{
  // 认证身份必须具有可定位组的账户。
  if (const auto& account = s->auth.identity->get_account(); account) {
    info.account_id = account->id;
  } else {
    return -ERR_METHOD_NOT_ALLOWED;
  }

  // 非法组名会在查找组属性前被拒绝。
  const std::string name = s->info.args.get("GroupName");
  if (!validate_iam_group_name(name, s->err.message)) {
    return -EINVAL;
  }

  // 校验 ARN 是否缺失或长度越界，执行时直接在集合内查找。
  policy_arn = s->info.args.get("PolicyArn");
  if (!validate_iam_policy_arn(policy_arn, s->err.message)) {
    return -EINVAL;
  }

  // look up group by GroupName
  // 取得组属性及其版本，以便后续只删除指定引用。
  int r = driver->load_group_by_name(this, y, info.account_id, name,
                                     info, attrs, objv);
  // 目标组不存在时直接报错，不进入区域间转发。
  if (r == -ENOENT) {
    s->err.message = "No such GroupName in the account";
    return -ERR_NO_SUCH_ENTITY;
  }
  return r;
}

// 对持有托管策略引用的组执行权限检查。
int RGWDetachGroupPolicy_IAM::verify_permission(optional_yield y)
{
  // 组的资源路径来自存储记录，与要移除的策略标识分开。
  const std::string resource_name = make_resource_name(info);
  const rgw::ARN arn{resource_name, "group", info.account_id, true};
  // 解除关联需要对应动作获准，添加权限不能替代它。
  if (verify_user_permission(this, s, arn, rgw::IAM::iamDetachGroupPolicy, true)) {
    return 0;
  }
  return -EACCES;
}

// 将解除请求转至元数据主区域并等待处理结果。
int RGWDetachGroupPolicy_IAM::forward_to_master(optional_yield y,
                                                const rgw::SiteConfig& site)
{
  RGWXMLDecoder::XMLParser parser;
  // 准备响应解析器失败时尚未发出解除请求。
  if (!parser.init()) {
    ldpp_dout(this, 0) << "ERROR: failed to initialize xml parser" << dendl;
    return -EINVAL;
  }

  // 清理请求参数里已由原始表单携带的组名、ARN 和协议字段。
  s->info.args.remove("GroupName");
  s->info.args.remove("PolicyArn");
  s->info.args.remove("Action");
  s->info.args.remove("Version");

  // 共用转发逻辑将远端状态和错误消息写回当前请求。
  int r = forward_iam_request_to_master(this, site, s->user->get_info(),
                                        post_body, parser, s->info, s->err, y);
  // 转发失败直接返回，保留本地已有引用。
  if (r < 0) {
    ldpp_dout(this, 20) << "ERROR: forward_iam_request_to_master failed with error code: " << r << dendl;
    return r;
  }
  return 0;
}

// 从组的托管属性中删除一个 ARN，保留其他关联。
void RGWDetachGroupPolicy_IAM::execute(optional_yield y)
{
  const rgw::SiteConfig& site = *s->penv.site;
  // 非主区域须先转发成功，才能按已解除处理本地缺失。
  if (!site.is_meta_master()) {
    op_ret = forward_to_master(y, site);
    if (op_ret) {
      return;
    }
  }

  // 写冲突后按组 ID 重读，每轮重新查找引用并判断区域角色。
  op_ret = retry_raced_group_write(this, y, driver, info, attrs, objv,
      [this, y, &site] {
        rgw::IAM::ManagedPolicies policies;
        // 属性缺失时沿用空集合，存在时解码出完整 ARN 集合。
        if (auto it = attrs.find(RGW_ATTR_MANAGED_POLICY); it != attrs.end()) try {
          decode(policies, it->second);
        // 集合损坏时停止写入，不能把无法解码当作已经解除。
        } catch (const buffer::error& err) {
          ldpp_dout(this, 0) << "ERROR: failed to decode user policies" << dendl;
          return -EIO;
        }

        // 直接按请求 ARN 匹配，无需重新加载所引用的策略文档。
        auto i = policies.arns.find(policy_arn);
        // 只有找不到指定关联时才需要区分主区域和本地副本。
        if (i == policies.arns.end()) {
          // 主区域已确认解除，本地缺少该引用也可返回成功。
          if (!site.is_meta_master()) {
            return 0; // delete succeeded on the master
          }
          // 主区域找不到关联则向请求者报告实体不存在。
          return -ERR_NO_SUCH_ENTITY;
        }
        // 移除匹配项，不影响同组关联的其他托管策略。
        policies.arns.erase(i);

        bufferlist bl;
        // 将剩余集合重新编码，即使已清空也写回此属性。
        encode(policies, bl);
        attrs[RGW_ATTR_MANAGED_POLICY] = std::move(bl);

        constexpr bool exclusive = false;
        // 携带读版本更新已有组，竞争失败会回到外层重试。
        return driver->store_group(this, y, info, attrs, objv, exclusive, &info);
      });
}

// 在解除请求完成后按结果生成协议响应。
void RGWDetachGroupPolicy_IAM::send_response()
{
  // 成功节点只包含请求元数据，无需回显已移除的 ARN。
  if (!op_ret) {
    dump_start(s); // <?xml block ?>
    Formatter* f = s->formatter;
    Formatter::ObjectSection response{*f, "DetachGroupPolicyResponse", RGW_REST_IAM_XMLNS};
    Formatter::ObjectSection metadata{*f, "ResponseMetadata"};
    f->dump_string("RequestId", s->trans_id);
    // /ResponseMetadata
    // /DetachGroupPolicyResponse
  }

  // 由公共路径发送状态并刷新确认或错误正文。
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this);
}


// ListAttachedGroupPolicies
// 从组的托管策略引用中按完整 ARN 排序分页。
class RGWListAttachedGroupPolicies_IAM : public RGWOp {
  // 列举操作不转发，工厂未向这个成员传入正文。
  bufferlist post_body;
  // 已加载的组信息决定授权账户和路径。
  RGWGroupInfo info;
  // 读取托管策略引用所用的组属性快照。
  rgw::sal::Attrs attrs;
  // 标记保存下一页首个待输出的完整 ARN。
  std::string marker;
  // 每页默认一百项，输出过程中记录剩余名额。
  int max_items = 100;

 public:
  // 获取目标组和客户端给出的分页限制。
  int init_processing(optional_yield y) override;
  // 检查列出该组托管策略的权限。
  int verify_permission(optional_yield y) override;
  // 将本页引用展开成名称和完整 ARN。
  void execute(optional_yield y) override;
  // 将列表解码结果交给公共回包逻辑。
  void send_response() override;

  // 跟踪名称明确列举的是已挂接的托管策略。
  const char* name() const override { return "list_attached_group_policies"; }
  // 操作类型区分托管引用和内联名称列表。
  RGWOpType get_type() override { return RGW_OP_LIST_ATTACHED_GROUP_POLICIES; }
};

// 在加载关联集合前检查账户、组名及页大小。
int RGWListAttachedGroupPolicies_IAM::init_processing(optional_yield y)
{
  // 未绑定账户时拒绝访问账户内的组。
  if (const auto& account = s->auth.identity->get_account(); account) {
    info.account_id = account->id;
  } else {
    return -ERR_METHOD_NOT_ALLOWED;
  }

  // 先验证 GroupName，再用它定位组属性。
  const std::string name = s->info.args.get("GroupName");
  if (!validate_iam_group_name(name, s->err.message)) {
    return -EINVAL;
  }

  // 标记保留完整字符串，后续按 ARN 顺序比较。
  marker = s->info.args.get("Marker");

  // 默认页大小只在参数缺省时采用，解析失败会被拒绝。
  int r = s->info.args.get_int("MaxItems", &max_items, max_items);
  // 显式限制最多一千项，此处没有排除零或负数。
  if (r < 0 || max_items > 1000) {
    s->err.message = "Invalid value for MaxItems";
    return -EINVAL;
  }

  // look up group by GroupName
  RGWObjVersionTracker objv_ignored;
  // 只读操作保留属性供授权后解码，无需保留写版本。
  r = driver->load_group_by_name(this, y, info.account_id, name,
                                 info, attrs, objv_ignored);
  // 缺失目标组要报错，已有组没有关联则返回空集合。
  if (r == -ENOENT) {
    s->err.message = "No such GroupName in the account";
    return -ERR_NO_SUCH_ENTITY;
  }
  return r;
}

// 按组资源判断能否枚举已关联的策略。
int RGWListAttachedGroupPolicies_IAM::verify_permission(optional_yield y)
{
  // ARN 由实际组路径生成，不使用分页标记作为授权目标。
  const std::string resource_name = make_resource_name(info);
  const rgw::ARN arn{resource_name, "group", info.account_id, true};
  // 未获列表权限时返回拒绝，避免展开托管引用。
  if (verify_user_permission(this, s, arn, rgw::IAM::iamListAttachedGroupPolicies, true)) {
    return 0;
  }
  return -EACCES;
}

// 从组属性恢复 ARN 集合，分页生成托管策略摘要。
void RGWListAttachedGroupPolicies_IAM::execute(optional_yield y)
{
  rgw::IAM::ManagedPolicies policies;
  // 缺少托管属性表示集合为空，有属性才尝试解码。
  if (auto p = attrs.find(RGW_ATTR_MANAGED_POLICY); p != attrs.end()) try {
    decode(policies, p->second);
  } catch (const buffer::error& err) {
    ldpp_dout(this, 0) << "ERROR: failed to decode user policies" << dendl;
    // 记录解码错误后仍会执行下方格式化，最终状态由错误码决定。
    op_ret = -EIO;
  }


  dump_start(s); // <?xml block ?>
  Formatter* f = s->formatter;
  Formatter::ObjectSection response{*f, "ListAttachedGroupPoliciesResponse", RGW_REST_IAM_XMLNS};
  {
    Formatter::ObjectSection result{*f, "ListAttachedGroupPoliciesResult"};

    // 按完整 ARN 找到首个不小于标记的引用，包含恰好相等的键。
    auto policy = policies.arns.lower_bound(marker);
    {
      Formatter::ArraySection arr{*f, "AttachedPolicies"};
      // 每个引用占一个名额，到达集合末尾或本页用尽时停止。
      for (; policy != policies.arns.end() && max_items > 0; ++policy, --max_items) {
        Formatter::ObjectSection result{*f, "member"};
        // 字符串视图借用集合元素，只在本轮编码时使用。
        std::string_view arn = *policy;
        // 取首个斜杠之后的全部文本作为名称，若无斜杠则省略名称。
        if (auto p = arn.find('/'); p != arn.npos) {
          encode_json("PolicyName", arn.substr(p + 1), f);
        }
        // 无论能否提取名称都输出完整 ARN。
        encode_json("PolicyArn", arn, f);
      }
    } // /AttachedPolicies
    // 迭代器未到末尾即有未输出的引用。
    const bool is_truncated = (policy != policies.arns.end());
    encode_json("IsTruncated", is_truncated, f);
    // 续页传回首个未输出的完整 ARN，不能使用截取后的短名。
    if (is_truncated) {
      encode_json("Marker", *policy, f);
    }
    // /ListAttachedUserPoliciesResult
  }
  // 在策略数组外记录本次列表请求标识。
  Formatter::ObjectSection metadata{*f, "ResponseMetadata"};
  f->dump_string("RequestId", s->trans_id);
  // /ResponseMetadata
  // /ListAttachedGroupPoliciesResponse
}

// 完成回调根据解码状态发送报头并刷新正文。
void RGWListAttachedGroupPolicies_IAM::send_response()
{
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this);
}


// 创建组工厂把原始正文交给新操作，实际账户在认证后确定。
RGWOp* make_iam_create_group_op(const ceph::bufferlist& post_body) {
  return new RGWCreateGroup_IAM(post_body);
}
// 查询组只读取请求上下文，工厂无需复制表单。
RGWOp* make_iam_get_group_op(const ceph::bufferlist&) {
  return new RGWGetGroup_IAM;
}
// 将包含新旧名称的正文交给更新操作以支持跨区域转发。
RGWOp* make_iam_update_group_op(const ceph::bufferlist& post_body) {
  return new RGWUpdateGroup_IAM(post_body);
}
// 构造保留删除表单的操作，判空推迟到授权后执行。
RGWOp* make_iam_delete_group_op(const ceph::bufferlist& post_body) {
  return new RGWDeleteGroup_IAM(post_body);
}
// 账户列组每次新建操作，分块发送状态不会跨请求复用。
RGWOp* make_iam_list_groups_op(const ceph::bufferlist&) {
  return new RGWListGroups_IAM;
}

// 为添加成员保留携带用户名与组名的正文。
RGWOp* make_iam_add_user_to_group_op(const ceph::bufferlist& post_body) {
  return new RGWAddUserToGroup_IAM(post_body);
}
// 将移除成员动作分派给更新用户关系的操作。
RGWOp* make_iam_remove_user_from_group_op(const ceph::bufferlist& post_body) {
  return new RGWRemoveUserFromGroup_IAM(post_body);
}
// 反查所属组只从上下文解析目标用户，不保留原始正文。
RGWOp* make_iam_list_groups_for_user_op(const ceph::bufferlist& unused) {
  return new RGWListGroupsForUser_IAM;
}

// 将含内联文档的表单传入写操作供转发使用。
RGWOp* make_iam_put_group_policy_op(const ceph::bufferlist& post_body) {
  return new RGWPutGroupPolicy_IAM(post_body);
}
// 单份策略读取无需转发，名称从请求参数中取得。
RGWOp* make_iam_get_group_policy_op(const ceph::bufferlist& unused) {
  return new RGWGetGroupPolicy_IAM;
}
// 删除内联策略明确构造按名称删除的操作，与按 ARN 解除关联分开。
RGWOp* make_iam_delete_group_policy_op(const ceph::bufferlist& post_body) {
  return new RGWDeleteGroupPolicy_IAM(post_body);
}
// 内联名称列表在本地组快照上分页，不传正文。
RGWOp* make_iam_list_group_policies_op(const ceph::bufferlist& unused) {
  return new RGWListGroupPolicies_IAM;
}
// 关联操作保存原始表单，执行时再确认托管策略是否可识别。
RGWOp* make_iam_attach_group_policy_op(const ceph::bufferlist& post_body) {
  return new RGWAttachGroupPolicy_IAM(post_body);
}
// 解除操作保留请求正文，以便主区域按同一 ARN 删除关联。
RGWOp* make_iam_detach_group_policy_op(const ceph::bufferlist& post_body) {
  return new RGWDetachGroupPolicy_IAM(post_body);
}
// 托管策略列表只依赖已解析参数，为每次查询独立保存分页位置。
RGWOp* make_iam_list_attached_group_policies_op(const ceph::bufferlist& unused) {
  return new RGWListAttachedGroupPolicies_IAM();
}

