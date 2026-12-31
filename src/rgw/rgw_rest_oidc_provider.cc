// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <errno.h>

#include "common/errno.h"
#include "common/Formatter.h"
#include "common/ceph_json.h"

#include "include/types.h"
#include "rgw_string.h"

#include "rgw_common.h"
#include "rgw_op.h"
#include "rgw_rest.h"
#include "rgw_rest_iam.h"
#include "rgw_rest_oidc_provider.h"
#include "rgw_oidc_provider.h"
#include "rgw_process_env.h"
#include "rgw_sal.h"

#define dout_subsys ceph_subsys_rgw

using namespace std;

// 将提供者写请求交给通用 IAM 转发逻辑，调用方只消费返回码和请求错误状态。
static int
forward_oidc_iam_request(
    RGWRESTOp* op,
    req_state* s,
    bufferlist& bl_post_body,
    optional_yield y)
{
  // 从当前请求环境取得主区路由所需的站点配置。
  const rgw::SiteConfig& site = *s->penv.site;
  RGWXMLDecoder::XMLParser parser;
  // 无法准备成功响应的解析器时，在发送前返回参数错误。
  if (!parser.init()) {
    ldpp_dout(op, 0) << "ERROR: failed to initialize xml parser" << dendl;
    return -EINVAL;
  }
  // 传递请求用户、原表单和可让出执行权的上下文，主区错误可写入当前请求。
  return forward_iam_request_to_master(
      op, site, s->user->get_info(), bl_post_body, parser, s->info, s->err, y);
}

// 提供者操作允许策略和用户能力两种授权途径。
int RGWRestOIDCProvider::verify_permission(optional_yield y)
{
  // 使用派生类绑定的动作和当前资源评估身份及会话策略。
  if (verify_user_permission(this, s, resource, action)) {
    return 0;
  }

  // 策略检查返回假时，基类会用请求用户的能力集调用下方检查。
  return RGWRESTOp::verify_permission(y);
}

// 只接受提供者类别中覆盖本次读写要求的能力。
int RGWRestOIDCProvider::check_caps(const RGWUserCaps& caps)
{
  // 将能力检查的结果直接交给请求权限阶段。
  return caps.check_cap("oidc-provider", perm);
}

// 执行阶段已经准备好成功正文，这里统一完成状态和响应头。
void RGWRestOIDCProvider::send_response()
{
  // 非零结果需要先映射为请求错误，成功时沿用已有状态。
  if (op_ret) {
    set_req_state_err(s, op_ret);
  }
  // 把当前请求状态写入 HTTP 状态行。
  dump_errno(s);
  // 在结束响应头时生成错误正文或刷出执行阶段准备的结果。
  end_header(s, this);
}


// format_creation_date() moved to rgw_oidc_provider.cc for reuse

// 创建时最多接收的客户端标识条数。
inline constexpr int MAX_OIDC_NUM_CLIENT_IDS = 100;
// 单个客户端标识按字符串字节数限长。
inline constexpr int MAX_OIDC_CLIENT_ID_LEN = 255;
// 创建时对指纹总条数设限，更新路径没有引用此常量。
inline constexpr int MAX_OIDC_NUM_THUMBPRINTS = 5;
// 单条指纹只检查字节上限，不要求恰好满长。
inline constexpr int MAX_OIDC_THUMBPRINT_LEN = 40;
// 创建请求按去前缀之前的网址字节数检查上限。
inline constexpr int MAX_OIDC_URL_LEN = 255;

// 在鉴权之前将表单中的网址和两类成员整理为待创建记录。
int RGWCreateOIDCProvider::init_processing(optional_yield y)
{
  // 保存请求中的原始网址，供后续查询返回。
  info.provider_url = s->info.args.get("Url");
  // 缺失或空网址无法构造目标资源，错误说明留给提前回包路径。
  if (info.provider_url.empty()) {
    s->err.message = "Missing required element Url";
    return -EINVAL;
  }
  // 超长网址直接拒绝，不截断后再做策略匹配。
  if (info.provider_url.size() > MAX_OIDC_URL_LEN) {
    s->err.message = "Url cannot exceed the maximum length of "
        + std::to_string(MAX_OIDC_URL_LEN);
    return -EINVAL;
  }

  // 获取解析后的参数表，一次遍历收集两种列表。
  auto val_map = s->info.args.get_params();
  // 每个参数按名称中的成员标记归类，不按数字下标重新排序。
  for (auto& it : val_map) {
    // 只要求键名包含客户端成员标记。
    if (it.first.find("ClientIDList.member.") != string::npos) {
      // 任一标识超长就终止整次创建。
      if (it.second.size() > MAX_OIDC_CLIENT_ID_LEN) {
        s->err.message = "ClientID cannot exceed the maximum length of "
            + std::to_string(MAX_OIDC_CLIENT_ID_LEN);
        return -EINVAL;
      }
      // 按遍历顺序追加，重复值也会计入总数。
      info.client_ids.emplace_back(it.second);
    }
    // 指纹标记独立检查，不依赖是否匹配客户端列表。
    if (it.first.find("ThumbprintList.member.") != string::npos) {
      // 超限时保留指纹专用错误消息。
      if (it.second.size() > MAX_OIDC_THUMBPRINT_LEN) {
        s->err.message = "Thumbprint cannot exceed the maximum length of "
            + std::to_string(MAX_OIDC_THUMBPRINT_LEN);
        return -EINVAL;
      }
      // 将原值纳入待写列表，此处未验证十六进制格式。
      info.thumbprints.emplace_back(it.second);
    }
  }

  // 创建只检查指纹数量上限，空列表不会在此报错。
  if (info.thumbprints.size() > MAX_OIDC_NUM_THUMBPRINTS) {
    s->err.message = "ThumbprintList cannot exceed the maximum size of "
        + std::to_string(MAX_OIDC_NUM_THUMBPRINTS);
    return -EINVAL;
  }

  // 客户端数量按收集到的成员条数计算。
  if (info.client_ids.size() > MAX_OIDC_NUM_CLIENT_IDS) {
    s->err.message = "ClientIDList cannot exceed the maximum size of "
        + std::to_string(MAX_OIDC_NUM_CLIENT_IDS);
    return -EINVAL;
  }

  // 有账户的身份使用账户编号作为提供者的归属键。
  if (const auto& acc = s->auth.identity->get_account(); acc) {
    info.tenant = acc->id;
  } else {
    // 无账户时沿用请求用户的租户命名空间。
    info.tenant = s->user->get_tenant();
  }
  // 对网址去前缀后拼接资源类型，类型末尾已有斜杠。
  resource = rgw::ARN(url_remove_prefix(info.provider_url),
                      "oidc-provider/", info.tenant, true);
  // 将本次授权使用的 ARN 同时存入记录并用于创建响应。
  info.arn = resource.to_string();
  // 创建时间取自本区初始化时的实时时钟。
  info.creation_date = format_creation_date(real_clock::now());

  return 0;
}

// 非主区先转发创建，再尝试在本地写入同一资源。
void RGWCreateOIDCProvider::execute(optional_yield y)
{
  const rgw::SiteConfig& site = *s->penv.site;
  // 元数据主区直接进入本地创建流程。
  if (!site.is_meta_master()) {
    // 转发只返回状态，不从主区响应覆盖本地创建时间。
    op_ret = forward_oidc_iam_request(this, s, bl_post_body, y);
    // 转发失败时不再执行本地写入。
    if (op_ret < 0) {
      ldpp_dout(this, -1)
          << "ERROR: forward_iam_request_to_master failed with error code: "
          << op_ret << dendl;
      return;
    }
  }

  // 排他创建禁止以新配置覆盖已有提供者。
  constexpr bool exclusive = true;
  RGWObjVersionTracker objv_tracker;
  // 把版本跟踪器传入驱动，最终结果以本地写入返回值为准。
  op_ret = driver->store_oidc_provider(this, y, info, exclusive, &objv_tracker);
  // 仅写入成功时生成结果，失败由公共回包函数处理。
  if (op_ret == 0) {
    s->formatter->open_object_section_in_ns("CreateOpenIDConnectProviderResponse", RGW_REST_IAM_XMLNS);
    s->formatter->open_object_section("CreateOpenIDConnectProviderResult");
    // 返回调用者后续查询或更新需要提交的资源 ARN。
    encode_json("OpenIDConnectProviderArn", info.arn, s->formatter);
    s->formatter->close_section();
    s->formatter->open_object_section("ResponseMetadata");
    // 用当前请求的事务标识关联创建结果。
    s->formatter->dump_string("RequestId", s->trans_id);
    s->formatter->close_section();
    s->formatter->close_section();
  }
}


// 逐段校验归属并分别输出策略资源和存储键，保留网址中的端口分隔符。
static int validate_provider_arn(const std::string& provider_arn,
                                 std::string_view tenant,
                                 rgw::ARN& resource, std::string& url,
                                 std::string& message)
{
  // 缺少必填 ARN 与后续各段格式错误使用不同提示。
  if (provider_arn.empty()) {
    message = "Missing required element OpenIDConnectProviderArn";
    return -EINVAL;
  }

  // teuthology runs keycloak on localhost:8080, and rgw::ARN::parse() rejects
  // that extra colon. aws docs say "The URL should not contain a port number."
  // but we'll be less strict about parsing

  // 只移动视图起点，原始参数在整个解析期间保持有效。
  std::string_view str = provider_arn;

  constexpr std::string_view arn_prefix = "arn:";
  // 首段必须是 ARN 标记，避免直接接受裸网址。
  if (!str.starts_with(arn_prefix)) {
    message = "Invalid value for OpenIDConnectProviderArn";
    return -EINVAL;
  }
  // 消耗已验证的前缀，下一段从分区名开始。
  str.remove_prefix(arn_prefix.size());

  constexpr std::string_view partition = "aws:";
  // 这里仅接受小写的 aws 分区。
  if (!str.starts_with(partition)) {
    message = "OpenIDConnectProviderArn partition must be aws";
    return -EINVAL;
  }
  // 记录已识别的分区，供后续策略匹配。
  resource.partition = rgw::Partition::aws;
  str.remove_prefix(partition.size());

  constexpr std::string_view service = "iam::";
  // 连续两个冒号同时限定 IAM 服务和空区域。
  if (!str.starts_with(service)) {
    message = "OpenIDConnectProviderArn service must be iam";
    return -EINVAL;
  }
  // 将服务写入输出资源后继续比较账户段。
  resource.service = rgw::Service::iam;
  str.remove_prefix(service.size());

  // 先匹配认证上下文给出的归属名称，再检查紧随其后的分隔符。
  if (!str.starts_with(tenant)) {
    message = "OpenIDConnectProviderArn account must match user tenant";
    return -EINVAL;
  }
  // 资源的账户字段取自已知归属，不能由请求任意指定。
  resource.account = tenant;
  str.remove_prefix(tenant.size());

  constexpr std::string_view resource_prefix = ":oidc-provider/";
  // 要求紧接冒号和资源类型，排除仅前缀相同的其他账户。
  if (!str.starts_with(resource_prefix)) {
    message = "Invalid ARN resource for OpenIDConnectProviderArn";
    return -EINVAL;
  }
  // 策略资源保留提供者类型，只去掉开头的冒号。
  resource.resource = str.substr(1); // trim leading :
  str.remove_prefix(resource_prefix.size());
  // 存储查询仅使用剩余网址，此处没有额外检查它是否为空。
  url = str;

  return 0;
}


// 删除前将目标限定在认证身份对应的提供者范围。
int RGWDeleteOIDCProvider::init_processing(optional_yield y)
{
  std::string_view account;
  // 优先选取认证账户，兼容没有账户的租户用户。
  if (const auto& acc = s->auth.identity->get_account(); acc) {
    account = acc->id;
  } else {
    account = s->user->get_tenant();
  }
  // 从表单读取完整资源标识，不能单独指定存储键。
  std::string provider_arn = s->info.args.get("OpenIDConnectProviderArn");
  // 解析失败时将原因写入请求，阻止进入删除阶段。
  return validate_provider_arn(provider_arn, account,
                               resource, url, s->err.message);
}

// 主区转发与本地删除各自都可能失败。
void RGWDeleteOIDCProvider::execute(optional_yield y)
{
  const rgw::SiteConfig& site = *s->penv.site;
  // 非主区先让主区处理原始删除请求。
  if (!site.is_meta_master()) {
    op_ret = forward_oidc_iam_request(this, s, bl_post_body, y);
    // 转发错误直接保留，不走下方本地错误转换。
    if (op_ret < 0) {
      ldpp_dout(this, -1)
          << "ERROR: forward_iam_request_to_master failed with error code: "
          << op_ret << dendl;
      return;
    }
  }
  // 按核验过的账户和网址删除，不再重新解析请求参数。
  op_ret = driver->delete_oidc_provider(this, y, resource.account, url);

  // 保留不存在和参数错误，其他负值统一改为内部错误。
  if (op_ret < 0 && op_ret != -ENOENT && op_ret != -EINVAL) {
    op_ret = ERR_INTERNAL_ERROR;
  }

  // 即使主区成功，本地不存在也不会生成成功响应。
  if (op_ret == 0) {
    s->formatter->open_object_section_in_ns("DeleteOpenIDConnectProviderResponse", RGW_REST_IAM_XMLNS);
    s->formatter->open_object_section("ResponseMetadata");
    // 删除成功仅返回当前请求标识。
    s->formatter->dump_string("RequestId", s->trans_id);
    s->formatter->close_section();
    s->formatter->close_section();
  }
}


// 查询前拆出策略检查与单项读取共用的目标。
int RGWGetOIDCProvider::init_processing(optional_yield y)
{
  std::string_view account;
  // 有账户时按账户查找，否则限定到请求用户租户。
  if (const auto& acc = s->auth.identity->get_account(); acc) {
    account = acc->id;
  } else {
    account = s->user->get_tenant();
  }
  // 查询参数必须给出提供者 ARN。
  std::string provider_arn = s->info.args.get("OpenIDConnectProviderArn");
  // 将解析结果保存到操作对象，供鉴权和执行分别使用。
  return validate_provider_arn(provider_arn, account,
                               resource, url, s->err.message);
}

// 按 IAM 单项查询结构展开提供者配置。
static void dump_oidc_provider(const RGWOIDCProviderInfo& info, Formatter *f)
{
  f->open_object_section("ClientIDList");
  // 逐条输出客户端标识，保留存储顺序和重复值。
  for (const auto& it : info.client_ids) {
    encode_json("member", it, f);
  }
  f->close_section();
  // 输出创建时保存的时间字符串。
  encode_json("CreateDate", info.creation_date, f);
  f->open_object_section("ThumbprintList");
  // 每条指纹独立编码为列表成员。
  for (const auto& it : info.thumbprints) {
    encode_json("member", it, f);
  }
  f->close_section();
  // 返回记录中的网址，保留构造 ARN 时去掉的前缀信息。
  encode_json("Url", info.provider_url, f);
}

// 单项查询直接读取本区记录，不向主区转发。
void RGWGetOIDCProvider::execute(optional_yield y)
{
  RGWOIDCProviderInfo info;
  // 只读请求无需取得后续写入使用的对象版本。
  op_ret = driver->load_oidc_provider(
      this, y, resource.account, url, info, nullptr);

  // 区分找不到目标、参数错误和其他存储故障。
  if (op_ret < 0 && op_ret != -ENOENT && op_ret != -EINVAL) {
    op_ret = ERR_INTERNAL_ERROR;
  }

  // 读取成功才打开结果节点，避免输出未填充的配置。
  if (op_ret == 0) {
    s->formatter->open_object_section_in_ns("GetOpenIDConnectProviderResponse", RGW_REST_IAM_XMLNS);
    s->formatter->open_object_section("ResponseMetadata");
    s->formatter->dump_string("RequestId", s->trans_id);
    s->formatter->close_section();
    s->formatter->open_object_section("GetOpenIDConnectProviderResult");
    // 将已加载的客户端列表、时间、指纹和网址写入结果。
    dump_oidc_provider(info, s->formatter);
    s->formatter->close_section();
    s->formatter->close_section();
  }
}



// 列表操作不解析单个目标，鉴权时沿用基类默认构造的资源。
void RGWListOIDCProviders::execute(optional_yield y)
{
  std::string_view account;
  // 枚举范围来自认证账户，无账户时取请求用户租户。
  if (const auto& acc = s->auth.identity->get_account(); acc) {
    account = acc->id;
  } else {
    account = s->user->get_tenant();
  }
  vector<RGWOIDCProviderInfo> result;
  // 一次向驱动请求该范围内的提供者记录。
  op_ret = driver->get_oidc_providers(this, y, account, result);

  // 枚举错误保留原返回码，由共同的发送路径转换。
  if (op_ret == 0) {
    s->formatter->open_object_section_in_ns("ListOpenIDConnectProvidersResponse", RGW_REST_IAM_XMLNS);
    s->formatter->open_object_section("ResponseMetadata");
    s->formatter->dump_string("RequestId", s->trans_id);
    s->formatter->close_section();
    s->formatter->open_object_section("ListOpenIDConnectProvidersResult");
    s->formatter->open_array_section("OpenIDConnectProviderList");
    // 每条记录只公开 ARN，具体配置须通过单项查询获取。
    for (const auto& it : result) {
      s->formatter->open_object_section("member");
      s->formatter->dump_string("Arn", it.arn);
      s->formatter->close_section();
    }
    s->formatter->close_section();
    s->formatter->close_section();
    s->formatter->close_section();
  }
}

// 为追加成员准备目标资源和单个客户端标识。
int RGWAddClientIdToOIDCProvider::init_processing(optional_yield y)
{
  std::string_view account;
  // 账户身份与传统租户身份分别使用各自的归属键。
  if (const auto& acc = s->auth.identity->get_account(); acc) {
    account = acc->id;
  } else {
    account = s->user->get_tenant();
  }
  std::string provider_arn = s->info.args.get("OpenIDConnectProviderArn");
  // 先从完整 ARN 中校验归属并拆出网址。
  auto ret = validate_provider_arn(provider_arn, account,
                               resource, url, s->err.message);
  // 目标有误时保留解析器给出的错误，不用成员错误覆盖。
  if (ret < 0) {
    return ret;
  }

  // 追加接口读取单个值，不扫描创建时的成员列表。
  client_id = s->info.args.get("ClientID");

  // 空标识视为缺少必填参数。
  if (client_id.empty()) {
    s->err.message = "Missing required element ClientID";
    ldpp_dout(this, 20) << "ERROR: ClientID is empty" << dendl;
    return -EINVAL;
  }

  // 超长标识在读取或转发提供者之前就被拒绝。
  if (client_id.size() > MAX_OIDC_CLIENT_ID_LEN) {
    s->err.message = "ClientID cannot exceed the maximum length of "
        + std::to_string(MAX_OIDC_CLIENT_ID_LEN);
    ldpp_dout(this, 20) << "ERROR: ClientID length exceeded " << MAX_OIDC_CLIENT_ID_LEN << dendl;
    return -EINVAL;
  }

  return 0;
}

// 根据本地快照判断是否需要追加，并把重复结果折算为成功。
void RGWAddClientIdToOIDCProvider::execute(optional_yield y)
{
  RGWOIDCProviderInfo info;
  // 读取和回写共用版本跟踪器，转发期间仍持有原读版本。
  RGWObjVersionTracker objv_tracker;
  // 先加载完整配置，以保留指纹等不参与本次修改的字段。
  op_ret = driver->load_oidc_provider(
      this, y, resource.account, url, info, &objv_tracker);

  // 本地读取失败时不会向主区发送追加请求。
  if (op_ret < 0) {
    // 仅保留目标缺失和参数错误的具体错误码。
    if (op_ret != -ENOENT && op_ret != -EINVAL) {
      op_ret = ERR_INTERNAL_ERROR;
    }
    return;
  }
  const rgw::SiteConfig& site = *s->penv.site;
  // 非主区在本地查重之前先转发。
  if (!site.is_meta_master()) {
    op_ret = forward_oidc_iam_request(this, s, bl_post_body, y);
    // 转发失败直接结束，即使本地已有相同成员也不改为成功。
    if (op_ret < 0) {
      ldpp_dout(this, -1)
          << "ERROR: forward_iam_request_to_master failed with error code: "
          << op_ret << dendl;
      return;
    }
  }

  // 在原列表中精确查找，命中时跳过本地写入。
  if(std::find(info.client_ids.begin(), info.client_ids.end(), client_id) != info.client_ids.end()) {
    op_ret = -EEXIST;
  } else {

    // 未命中就追加，此处没有再次检查创建时的总数上限。
    info.client_ids.emplace_back(client_id);

    // 允许更新已有记录，并将读版本一并交给驱动。
    constexpr bool exclusive = false;
    op_ret = driver->store_oidc_provider(
        this, y, info, exclusive, &objv_tracker);
  }
  // 查重或存储返回的已存在都会被统一视为成功。
  if (op_ret == 0 || op_ret == -EEXIST) {
    op_ret = 0;
    s->formatter->open_object_section("AddClientIDToOpenIDConnectProviderResponse");
    s->formatter->open_object_section("ResponseMetadata");
    s->formatter->dump_string("RequestId", s->trans_id);
    s->formatter->close_section();
    s->formatter->open_object_section("AddClientIDToOpenIDConnectProviderResponse");
    // 返回本次持有的配置快照，没有重新向驱动读取。
    dump_oidc_provider(info, s->formatter);
    s->formatter->close_section();
    s->formatter->close_section();
  }
}

// 移除成员前验证提供者归属和客户端标识。
int
RGWRemoveClientIdFromOIDCProvider::init_processing(optional_yield y)
{
  std::string_view account;
  // 认证账户优先，无账户时使用请求用户的租户。
  if (const auto& acc = s->auth.identity->get_account(); acc) {
    account = acc->id;
  } else {
    account = s->user->get_tenant();
  }
  std::string provider_arn = s->info.args.get("OpenIDConnectProviderArn");
  // 校验目标 ARN 并保留后续读取需要的网址。
  auto ret = validate_provider_arn(provider_arn, account,
                               resource, url, s->err.message);
  // 解析失败直接向请求框架返回该错误。
  if (ret < 0) {
    return ret;
  }

  // 从表单取得要精确匹配的单个标识。
  client_id = s->info.args.get("ClientID");

  // 不允许用空值指代全部客户端。
  if (client_id.empty()) {
    s->err.message = "Missing required element ClientID";
    ldpp_dout(this, 20) << "ERROR: ClientID is empty" << dendl;
    return -EINVAL;
  }

  // 与追加接口采用相同的单项字节上限。
  if (client_id.size() > MAX_OIDC_CLIENT_ID_LEN) {
    s->err.message = "ClientID cannot exceed the maximum length of "
        + std::to_string(MAX_OIDC_CLIENT_ID_LEN);
    ldpp_dout(this, 20) << "ERROR: ClientID length exceeded " << MAX_OIDC_CLIENT_ID_LEN << dendl;
    return -EINVAL;
  }

  return 0;
}

// 在已有记录中删除首个匹配项，找不到成员时无需本地写入。
void
RGWRemoveClientIdFromOIDCProvider::execute(optional_yield y)
{
  RGWOIDCProviderInfo info;
  // 记录读取时的对象版本，供后续非排他写使用。
  RGWObjVersionTracker objv_tracker;
  // 读取当前提供者的全部配置，其他字段随记录保留。
  op_ret = driver->load_oidc_provider(
      this, y, resource.account, url, info, &objv_tracker);

  // 本地记录不可读时提前返回，尚未发起转发。
  if (op_ret < 0) {
    // 缺失和参数错误之外的读取失败归为内部错误。
    if (op_ret != -ENOENT && op_ret != -EINVAL) {
      op_ret = ERR_INTERNAL_ERROR;
    }
    return;
  }
  const rgw::SiteConfig& site = *s->penv.site;
  // 非主区即使本地没有该成员也先转发移除请求。
  if (!site.is_meta_master()) {
    op_ret = forward_oidc_iam_request(this, s, bl_post_body, y);
    // 主区转发未成功时不能继续删除本地成员。
    if (op_ret < 0) {
      ldpp_dout(this, -1)
          << "ERROR: forward_iam_request_to_master failed with error code: "
          << op_ret << dendl;
      return;
    }
  }

  // 定位首个相同标识，若存在重复值则其余项仍会保留。
  auto position = std::find(info.client_ids.begin(), info.client_ids.end(), client_id);

  // 只有找到目标才修改向量并提交新版本。
  if(position != info.client_ids.end()) {
    info.client_ids.erase(position);
    constexpr bool exclusive = false;
    // 将缩短后的列表连同读取版本交给驱动，不在这里重试冲突。
    op_ret = driver->store_oidc_provider(
        this, y, info, exclusive, &objv_tracker);
  }

  // 未找到成员时沿用读取或转发的成功状态。
  if (op_ret == 0) {
    op_ret = 0;
    s->formatter->open_object_section("RemoveClientIDFromOpenIDConnectProviderResponse");
    s->formatter->open_object_section("ResponseMetadata");
    s->formatter->dump_string("RequestId", s->trans_id);
    s->formatter->close_section();
    s->formatter->open_object_section("RemoveClientIDFromOpenIDConnectProviderResponse");
    // 回显移除后的本地配置，未命中时内容保持原样。
    dump_oidc_provider(info, s->formatter);
    s->formatter->close_section();
    s->formatter->close_section();
  }
}

// 从请求构造完整替换列表，避免把旧指纹隐式带入新列表。
int RGWUpdateOIDCProviderThumbprint::init_processing(optional_yield y)
{
  std::string_view account;
  // 用认证账户或请求用户租户限制可更新的目标。
  if (const auto& acc = s->auth.identity->get_account(); acc) {
    account = acc->id;
  } else {
    account = s->user->get_tenant();
  }
  std::string provider_arn = s->info.args.get("OpenIDConnectProviderArn");
  // 校验目标后分别保存策略资源和存储查询键。
  auto ret = validate_provider_arn(provider_arn, account,
                               resource, url, s->err.message);
  // 目标无效时不再检查指纹成员。
  if (ret < 0) {
    return ret;
  }

  // 从已解析的参数表中提取本次提供的指纹。
  auto val_map = s->info.args.get_params();
  /* From AWS documentation here: https://docs.aws.amazon.com/IAM/latest/APIReference/API_UpdateOpenIDConnectProviderThumbprint.html
  The list that you pass with this operation completely replaces the existing list of thumbprints. (The lists are not merged.) */
  // 遍历全部参数，仅收集键名含指纹成员标记的值。
  for (auto& it : val_map) {
    if (it.first.find("ThumbprintList.member.") != string::npos) {
        // 任一成员超过字节上限就拒绝整组替换。
        if (it.second.size() > MAX_OIDC_THUMBPRINT_LEN) {
          s->err.message = "Thumbprint cannot exceed the maximum length of "
              + std::to_string(MAX_OIDC_THUMBPRINT_LEN);
          ldpp_dout(this, 20) << "ERROR: Thumbprint exceeds maximum length of " << MAX_OIDC_THUMBPRINT_LEN << dendl;
          return -EINVAL;
        }
        // 逐项保留请求值，此处没有按内容去重。
        thumbprints.emplace_back(it.second);
    }
  }

  // 要求至少收集到一项，此处没有套用创建时的五项上限。
  if (thumbprints.empty()) {
    s->err.message = "Missing required element ThumbprintList";
    ldpp_dout(this, 20) << "ERROR: Thumbprints list is empty" << dendl;
    return -EINVAL;
  }

  return 0;
}

// 先取得完整记录，再只替换其中的指纹字段。
void RGWUpdateOIDCProviderThumbprint::execute(optional_yield y)
{
  RGWOIDCProviderInfo info;
  // 保留读版本以便写入时检测期间发生的变更。
  RGWObjVersionTracker objv_tracker;
  // 读取本区配置，保留网址和客户端列表。
  op_ret = driver->load_oidc_provider(
      this, y, resource.account, url, info, &objv_tracker);

  // 读取失败会阻止后续主区转发和本地写入。
  if (op_ret < 0) {
    // 对目标缺失和参数错误以外的负值隐藏底层细节。
    if (op_ret != -ENOENT && op_ret != -EINVAL) {
      op_ret = ERR_INTERNAL_ERROR;
    }
    return;
  }
  const rgw::SiteConfig& site = *s->penv.site;
  // 非主区先提交原始表单，随后才修改本地快照。
  if (!site.is_meta_master()) {
    op_ret = forward_oidc_iam_request(this, s, bl_post_body, y);
    // 转发错误保持原值，公共回包路径负责输出。
    if (op_ret < 0) {
      ldpp_dout(this, -1)
          << "ERROR: forward_iam_request_to_master failed with error code: "
          << op_ret << dendl;
      return;
    }
  }

  // 移入整个新向量，旧列表中未提交的项随之移除。
  info.thumbprints = std::move(thumbprints);

  constexpr bool exclusive = false;
  // 用原读版本更新已有记录，失败时本函数没有重读或回滚主区。
  op_ret = driver->store_oidc_provider(this, y, info, exclusive, &objv_tracker);
  // 本地写入成功后才编码结果，以下沿用添加客户端的响应节点名。
  if (op_ret == 0) {
    s->formatter->open_object_section("AddClientIDToOpenIDConnectProviderResponse");
    s->formatter->open_object_section("ResponseMetadata");
    s->formatter->dump_string("RequestId", s->trans_id);
    s->formatter->close_section();
    s->formatter->open_object_section("AddClientIDToOpenIDConnectProviderResponse");
    // 返回的配置包含刚替换的指纹列表。
    dump_oidc_provider(info, s->formatter);
    s->formatter->close_section();
    s->formatter->close_section();
  }
}
