// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <algorithm>
#include <boost/tokenizer.hpp>
#include <optional>
#include <regex>
#include "include/function2.hpp"
#include "rgw_account.h"
#include "rgw_iam_policy.h"
#include "rgw_rest_pubsub.h"
#include "rgw_pubsub.h"
#include "rgw_op.h"
#include "rgw_rest.h"
#include "rgw_rest_s3.h"
#include "rgw_arn.h"
#include "rgw_auth_s3.h"
#include "services/svc_zone.h"
#include "common/dout.h"
#include "rgw_url.h"
#include "rgw_process_env.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw

// 判断本次网关请求能否携带凭据，检查的是客户端到网关的传输环境。
bool verify_transport_security(CephContext *cct, const RGWEnv& env) {
  // 先按网关配置和请求环境识别安全传输。
  const auto is_secure = rgw_transport_is_secure(cct, env);
  // 仅显式开启明文例外时才放行不安全连接。
  if (!is_secure && g_conf().get_val<bool>("rgw_allow_notification_secrets_in_cleartext")) {
    ldout(cct, 0) << "WARNING: bypassing endpoint validation, allows sending secrets over insecure transport" << dendl;
    return true;
  }
  return is_secure;
}

// make sure that endpoint is a valid URL
// make sure that if user/password are passed inside URL, it is over secure connection
// update rgw_pubsub_dest to indicate that a password is stored in the URL
// 合并两种来源的端点凭据，校验配对关系并为后续读取标记敏感内容。
bool validate_and_update_endpoint_secret(rgw_pubsub_dest& dest, CephContext *cct,
                                         const req_info& ri, std::string& message)
{
  // 无推送地址时直接通过，此路径不检查后面的独立凭据参数。
  if (dest.push_endpoint.empty()) {
    return true;
  }
  std::string user;
  std::string password;
  // 从地址解析用户信息，解析失败时给请求留下具体原因。
  if (!rgw::parse_url_userinfo(dest.push_endpoint, user, password)) {
    message = "Malformed URL for push-endpoint";
    return false;
  }

  const auto& args=ri.args;
  // 可选参数区分未提供和显式提供空值。
  auto topic_user_name=args.get_optional("user-name");
  auto topic_password=args.get_optional("password");

  // check if username/password was already supplied via topic attributes
  // and if also provided as part of the endpoint URL issue a warning
  // 显式用户名优先，即使它是空字符串。
  if (topic_user_name.has_value()) {
    // 两处同时提供用户名只写提示，不直接拒绝。
    if (!user.empty()) {
      message = "Username provided via both topic attributes and endpoint URL: using topic attributes";
    }
    user = topic_user_name.get();
  }
  // 密码独立选择来源，最后再检查组合结果。
  if (topic_password.has_value()) {
    // 重复的密码提示可覆盖前面的用户名提示。
    if (!password.empty()) {
      message = "Password provided via both topic attributes and endpoint URL: using topic attributes";
    }
    password = topic_password.get();
  }

  // 合并后必须同时为空或同时非空。
  if (user.empty() != password.empty()) {
    message = "Username and password must be provided together";
    return false;
  }
  // 成对非空时把目标标记为含凭据，供查询响应检查。
  if (!user.empty()) {
    dest.stored_secret = true;
    // 当前连接不允许传输凭据时拒绝继续写入。
    if (!verify_transport_security(cct, *ri.env)) {
      message = "Topic contains secrets that must be transmitted over a secure transport";
      return false;
    }
  }

  // check for mTLS key password - also a secret that requires secure transport
  // 客户端私钥口令独立于用户名密码对。
  auto ssl_key_password = args.get_optional("ssl-key-password");
  // 非空口令也会置位，函数没有在无口令时清除旧标记。
  if (ssl_key_password.has_value() && !ssl_key_password->empty()) {
    dest.stored_secret = true;
    // 即使没有用户密码，也要对私钥口令执行传输检查。
    if (!verify_transport_security(cct, *ri.env)) {
      message = "Topic contains secrets that must be transmitted over a secure transport";
      return false;
    }
  }

  return true;
}

// 严格模式下限制主题名长度和完整字符集合。
bool validate_topic_name(const std::string& name, std::string& message)
{
  constexpr size_t max_topic_name_length = 256;
  // 先按字符串字节数拒绝超过上限的名称。
  if (name.size() > max_topic_name_length) {
    message = "Name cannot be longer than 256 characters";
    return false;
  }

  // 至少需要一个允许的 ASCII 字符。
  std::regex pattern("[A-Za-z0-9_-]+");
  // 整串匹配，不能只凭合法前缀通过校验。
  if (!std::regex_match(name, pattern)) {
    message = "Name must be made up of only uppercase and lowercase "
        "ASCII letters, numbers, underscores, and hyphens";
    return false;
  }
  return true;
}

// 解析请求中的主题资源标识，将缺参与格式错误分开报告。
auto validate_topic_arn(const std::string& str, std::string& message)
  -> boost::optional<rgw::ARN>
{
  // 完全缺失时不进入通用资源标识解析。
  if (str.empty()) {
    message = "Missing required element TopicArn";
    return boost::none;
  }
  // 交由通用解析器拆分账户和资源等字段。
  auto arn = rgw::ARN::parse(str);
  // 后续取资源段作为主题名，因此还需排除空资源。
  if (!arn || arn->resource.empty()) {
    message = "Invalid value for TopicArn";
    return boost::none;
  }
  return arn;
}

// 从所有者变体取得主题命名空间，返回引用依赖原所有者存活。
const std::string& get_account_or_tenant(const rgw_owner& owner)
{
  return std::visit(fu2::overload(
      // 普通用户按租户划分主题。
      [] (const rgw_user& u) -> const std::string& { return u.tenant; },
      // 账户所有者直接以账户标识划分主题。
      [] (const rgw_account_id& a) -> const std::string& { return a; }
      ), owner);
}

// 查询时沿用写入目标中的敏感标记，不重新解析地址。
bool topic_has_endpoint_secret(const rgw_pubsub_topic& topic) {
    return topic.dest.stored_secret;
}

// 列表中任一主题含凭据就需要保护整页响应。
bool topics_has_endpoint_secret(const rgw_pubsub_topics& topics) {
    // 遍历当前结果，首次命中即可停止。
    for (const auto& topic : topics.topics) {
        if (topic_has_endpoint_secret(topic.second)) return true;
    }
    return false;
}

// 只有同时配置推送地址和持久化时才需要通知队列。
static bool topic_needs_queue(const rgw_pubsub_dest& dest)
{
  return !dest.push_endpoint.empty() && dest.persistent;
}

// 按网关的主体校验配置解析策略，把解析错误保留给请求方。
auto get_policy_from_text(req_state* const s, const std::string& policy_text)
  -> boost::optional<rgw::IAM::Policy>
{
  try {
    // 创建策略时不传租户限定指针。
    return rgw::IAM::Policy(
        s->cct, nullptr, policy_text,
        s->cct->_conf.get_val<bool>("rgw_policy_reject_invalid_principals"));
  // 语法异常转换为空结果，由调用方区分写入错误与鉴权失败。
  } catch (rgw::IAM::PolicyParseException& e) {
    ldout(s->cct, 1) << "failed to parse policy: '" << policy_text
                     << "' with error: " << e.what() << dendl;
    // 将解析器给出的具体原因带回请求状态。
    s->err.message = e.what();
    return boost::none;
  }
}

using rgw::IAM::Effect;

// 综合资源策略、身份策略和会话策略，再处理没有明确裁决的身份。
bool verify_topic_permission(const DoutPrefixProvider* dpp, req_state* s,
                             const rgw_owner& owner, const rgw::ARN& arn,
                             const boost::optional<rgw::IAM::Policy>& policy,
                             uint64_t op)
{
  // 以目标主题的资源标识和既有所有者参与权限计算。
  const auto effect = evaluate_resource_permission(
      dpp, s->env, *s->auth.identity, op, arn, arn, owner, policy,
      s->iam_identity_policies, s->session_policies);
  // 明确拒绝时不再尝试所有权回退。
  if (effect == Effect::Deny) {
    return false;
  }
  // 明确允许时无需进入后面的默认权限判断。
  if (effect == Effect::Allow) {
    return true;
  }

  // A capped identity (e.g. a project reader) may reach a topic only within
  // its perm_mask (reads) or via an explicit policy Allow (handled above):
  // the ownership and publish/legacy default-allows below never lift the cap.
  // 对权限受限的身份先检查掩码，避免后续兼容分支放宽限制。
  if (is_capped_keystone_identity(s->perm_mask, *s->auth.identity)) {
    // 将主题动作转换为权限位，与身份掩码和所有权一起检查。
    return verify_owner_permission(*s->auth.identity, s->perm_mask, owner,
                                   rgw::IAM::op_to_perm(op));
  }

  // 账户用户在策略没有明确允许时直接拒绝。
  if (s->auth.identity->get_account()) {
    // enforce implicit deny for account users
    return false;
  }

  // non-account users fall back to ownership
  // 非账户身份在未被拒绝时可凭资源所有权通过。
  if (s->auth.identity->is_owner_of(owner)) {
    ldpp_dout(dpp, 10) << __func__ << ": granted to resource owner" << dendl;
    return true;
  }

  // 只有没有资源策略时才启用下面的兼容规则。
  if (!policy) {
    // 发布动作可按配置免除显式发布策略要求。
    if (op == rgw::IAM::snsPublish &&
        !s->cct->_conf->rgw_topic_require_publish_policy) {
      return true;
    }

    // 兼容未保存原所有者的旧主题。
    if (std::visit([] (const auto& o) { return o.empty(); }, owner)) {
      // if we don't know the original user and there is no policy
      // we will not reject the request.
      // this is for compatibility with versions that did not store the user in the topic
      return true;
    }
  }

  // 所有回退路径都不适用时留下拒绝原因。
  s->err.message = "Topic was created by another user.";
  return false;
}

// parse topic policy if present and evaluate permissions
// 从已有主题读取策略，复用统一的所有权和动作检查。
bool verify_topic_permission(const DoutPrefixProvider* dpp, req_state* s,
                             const rgw_pubsub_topic& topic,
                             const rgw::ARN& arn, uint64_t op)
{
  boost::optional<rgw::IAM::Policy> policy;
  // 空策略直接进入无资源策略的判断。
  if (!topic.policy_text.empty()) {
    // 有文本时先构造可参与鉴权的策略对象。
    policy = get_policy_from_text(s, topic.policy_text);
    // 无法解析的已有策略直接拒绝，不能降级为无策略。
    if (!policy) {
      return false;
    }
  }

  // 使用存储的所有者，避免按当前调用者认定归属。
  return verify_topic_permission(dpp, s, topic.owner, arn, policy, op);
}

// 仅当本区不是元数据主区且所有区域组都支持新版通知时转发写请求。
bool should_forward_request_to_master(req_state* s, rgw::sal::Driver* driver) {
  return (!driver->is_meta_master() &&
          rgw::all_zonegroups_support(*s->penv.site,
                                      rgw::zone_features::notification_v2));
}

// command (AWS compliant):
// POST
// Action=CreateTopic&Name=<topic-name>[&OpaqueData=data][&push-endpoint=<endpoint>[&persistent][&<arg1>=<value1>]]
// 创建或覆盖主题，分开处理资源授权、持久队列和主题元数据。
class RGWPSCreateTopicOp : public RGWOp {
  private:
  // 保存原始表单供元数据主区处理。
  bufferlist bl_post_body;
  // 请求名称同时作为元数据键和资源段。
  std::string topic_name;
  // 完整标识供鉴权和成功响应使用。
  rgw::ARN topic_arn;
  // 已有主题提供覆盖授权依据和原分片布局。
  std::optional<rgw_pubsub_topic> topic;
  // 汇集本次推送参数和队列位置。
  rgw_pubsub_dest dest;
  // 原样保留调用者附带的通知数据。
  std::string opaque_data;
  // 保存通过语法检查的策略原文。
  std::string policy_text;

  // 把表单拆成主题字段、推送参数和响应所需的资源标识。
  int get_params() {
    topic_name = s->info.args.get("Name");
    // 放宽名称规则也不接受空名称。
    if (topic_name.empty() ||
        (!s->get_cct()->_conf.get_val<bool>("rgw_relaxed_topic_names") &&
        !validate_topic_name(topic_name, s->err.message))
       ) {
      return -EINVAL;
    }

    // 透传数据独立于端点参数保存。
    opaque_data = s->info.args.get("OpaqueData");

    // 地址和持久化开关共同决定是否建队列。
    dest.push_endpoint = s->info.args.get("push-endpoint");
    // 未指定开关时默认不持久化。
    s->info.args.get_bool("persistent", &dest.persistent, false);
    // 存活期按秒计算，未覆盖时使用全局配置标记。
    s->info.args.get_int("time_to_live", reinterpret_cast<int *>(&dest.time_to_live), rgw::notify::DEFAULT_GLOBAL_VALUE);
    // 重试上限按次数计，消费端把零视为不按次数过期。
    s->info.args.get_int("max_retries", reinterpret_cast<int *>(&dest.max_retries), rgw::notify::DEFAULT_GLOBAL_VALUE);
    // 两次投递尝试的最短等待时间以秒为单位。
    s->info.args.get_int("retry_sleep_duration", reinterpret_cast<int *>(&dest.retry_sleep_duration), rgw::notify::DEFAULT_GLOBAL_VALUE);

    // 在拆除表单字段前校验地址及独立凭据。
    if (!validate_and_update_endpoint_secret(dest, s->cct, s->info, s->err.message)) {
      return -EINVAL;
    }
    // Store topic Policy.
    policy_text = s->info.args.get("Policy");
    // 非空策略必须可解析，失败按策略文档错误返回。
    if (!policy_text.empty() && !get_policy_from_text(s, policy_text)) {
      return -ERR_MALFORMED_DOC;
    }

    // Remove the args that are parsed, so the push_endpoint_args only contains
    // necessary one's which is parsed after this if. but only if master zone,
    // else we do not remove as request is forwarded to master.
    // 本地处理时移除已解析字段，转发路径保留原参数。
    if (!should_forward_request_to_master(s, driver)) {
      s->info.args.remove("OpaqueData");
      s->info.args.remove("push-endpoint");
      s->info.args.remove("persistent");
      s->info.args.remove("time_to_live");
      s->info.args.remove("max_retries");
      s->info.args.remove("retry_sleep_duration");
      s->info.args.remove("Policy");
    }
    // 将剩余参数拼成端点查询串，转发路径也会经过此循环。
    for (const auto& param : s->info.args.get_params()) {
      // 排除分发动作、资源名称和请求载荷摘要。
      if (param.first == "Action" || param.first == "Name" || param.first == "PayloadHash") {
        continue;
      }
      // 编码参数值以免值中的分隔符被解释成新参数。
      dest.push_endpoint_args.append(param.first+"="+url_encode(param.second, true)+"&");
    }

    // 仅在写入过参数时删除最后的连接符。
    if (!dest.push_endpoint_args.empty()) {
      // remove last separator
      dest.push_endpoint_args.pop_back();
    }

    // dest object only stores endpoint info
    // 目标内只保存主题名，完整标识另行构造。
    dest.arn_topic = topic_name;
    // the topic ARN will be sent in the reply
    // 以区域组名称、所属账户或租户及主题名组成 SNS 标识。
    topic_arn = rgw::ARN{rgw::Partition::aws, rgw::Service::sns,
        driver->get_zone()->get_zonegroup().get_name(),
        get_account_or_tenant(s->owner.id), topic_name};
    return 0;
  }

 public:
  // 接管处理器已读完的表单缓冲区。
  explicit RGWPSCreateTopicOp(bufferlist bl_post_body)
    : bl_post_body(std::move(bl_post_body)) {}

  // 在鉴权前确认格式支持并取得可能已经存在的资源。
  int init_processing(optional_yield y) override {
    // 参数不合法时停止，避免查询错误的命名空间。
    int ret = get_params();
    if (ret < 0) {
      return ret;
    }
    // 完成通用操作初始化，失败时不再加载旧主题。
    ret = RGWOp::init_processing(y);
    if (ret < 0) {
      return ret;
    }

      // account users require the notification_v2 format to index the topic metadata
    // 账户主题依赖新版索引，任一区域组不支持都会拒绝创建。
    if (s->auth.identity->get_account() &&
        !rgw::all_zonegroups_support(*s->penv.site, rgw::zone_features::notification_v2)) {
      s->err.message = "The 'notification_v2' zone feature must be enabled "
          "to create topics in an account";
      return -EINVAL;
    }

    // try to load existing topic for owner and policy
    // 按请求所有者确定创建和查重范围。
    const RGWPubSub ps(driver, get_account_or_tenant(s->owner.id), *s->penv.site);
    rgw_pubsub_topic result;
    // 读出同名主题以区分新建与覆盖。
    ret = ps.get_topic(this, topic_name, result, y, nullptr);
    // 只有明确不存在时才能进入新建授权路径。
    if (ret == -ENOENT) {
      // topic not present
    // 其他读取错误不能按资源缺失处理。
    } else if (ret < 0) {
      ldpp_dout(this, 1) << "failed to read topic '" << topic_name
          << "', with error:" << ret << dendl;
      return ret;
    } else {
      // 保留旧主题供鉴权和队列复用。
      topic = std::move(result);
    }
    return 0;
  }

  // 依据查重结果选择已有资源授权或新资源授权。
  int verify_permission(optional_yield y) override {
    // 已存在时按旧策略检查覆盖权，不能用待写入的策略自行授权。
    if (topic) {
      // consult topic policy for overwrite permission
      // 覆盖也要求创建主题动作通过检查。
      if (!verify_topic_permission(this, s, *topic, topic_arn,
                                   rgw::IAM::snsCreateTopic)) {
        return -ERR_AUTHORIZATION;
      }
    } else {
      // if no topic policy exists, just check identity policies for denies
      // account users require an Allow, non-account users just check for Deny
      // 账户身份必须获得允许，非账户身份沿用兼容规则。
      const bool mandatory_policy{s->auth.identity->get_account()};
      // 用刚生成的资源标识检查创建动作。
      if (!verify_user_permission(this, s, topic_arn,
                                  rgw::IAM::snsCreateTopic,
                                  mandatory_policy)) {
        return -ERR_AUTHORIZATION;
      }
    }
    return 0;
  }

  // 执行前沿用网关的请求预处理和继续发送应答。
  void pre_exec() override {
    rgw_bucket_object_pre_exec(s);
  }
  // 转发并准备队列后提交主题元数据。
  void execute(optional_yield) override;

  // 为创建操作提供请求名称。
  const char* name() const override { return "pubsub_topic_create"; }
  // 标记为主题创建操作，供框架识别。
  RGWOpType get_type() override { return RGW_OP_PUBSUB_TOPIC_CREATE; }
  // 按写类操作检查访问掩码。
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }

  // 把创建结果转换成 SNS 响应，成功时返回完整主题标识。
  void send_response() override {
    // 先将操作返回码映射到请求错误状态。
    if (op_ret) {
      set_req_state_err(s, op_ret);
    }
    dump_errno(s);
    end_header(s, this, "application/xml");

    // 错误头已发送时不再输出成功结果。
    if (op_ret < 0) {
      return;
    }

    const auto f = s->formatter;
    f->open_object_section_in_ns("CreateTopicResponse", RGW_REST_SNS_XMLNS);
    f->open_object_section("CreateTopicResult");
    // 后续桶通知配置可用该标识引用主题。
    encode_xml("TopicArn", topic_arn.to_string(), f);
    f->close_section(); // CreateTopicResult
    f->open_object_section("ResponseMetadata");
    encode_xml("RequestId", s->trans_id, f);
    f->close_section(); // ResponseMetadata
    f->close_section(); // CreateTopicResponse
    // 刷出已生成的响应并重置格式器。
    rgw_flush_formatter_and_reset(s, f);
  }
};

// 主区转发、队列创建和本地元数据写入按顺序执行。
void RGWPSCreateTopicOp::execute(optional_yield y) {
  // master request will replicate the topic creation.
  // 需要转发时先让元数据主区处理同一份请求。
  if (should_forward_request_to_master(s, driver)) {
    // 传入原始表单和调用者身份，保留主区返回的错误信息。
    op_ret = rgw_forward_request_to_master(
        this, *s->penv.site, s->owner.id, &bl_post_body, nullptr, s->info, s->err, y);
    // 转发失败时不再创建本地分片。
    if (op_ret < 0) {
      ldpp_dout(this, 4)
          << "CreateTopic forward_request_to_master returned ret = " << op_ret
          << dendl;
      return;
    }
  }

  // if we already have an existing persistent queue - do nothing - resharding not supported
  // if we don't have a persistent queue already, just make shards or a single based on dest's num_shards from config

  // 从旧目标配置判断是否已有持久队列，不逐个探测分片。
  const bool already_persistent = topic && topic_needs_queue(topic->dest); 
  // 仅从无队列转为需要队列时按当前配置创建。
  if (!already_persistent && topic_needs_queue(dest)) {
    // initialize the persistent queue's location, using ':' as the namespace
    // delimiter because its inclusion in a TopicName would break ARNs
    // new persistent topics to have shards - loading num_shards from config for sharding persistent bucket notifications
    // 新队列采用当前配置的分片数。
    dest.num_shards = s->get_cct()->_conf.get_val<uint64_t>("rgw_bucket_persistent_notif_num_shards"); 
    // 配置为零时仍按单分片创建。
    if(dest.num_shards == 0) {
      dest.num_shards = 1;
    }
    // 使用账户或租户前缀隔离同名主题的队列。
    dest.persistent_queue = string_cat_reserve(
        get_account_or_tenant(s->owner.id), ":", topic_name);
    // 按目标生成的分片名逐个创建后端队列。
    for(const auto& q: dest.get_shard_names()){
      ldpp_dout(this, 20) << "CreateTopic Action creating persistent topic queue: " << q << dendl;
      // 每个分片单独提交给存储驱动。
      op_ret = driver->add_persistent_topic(this, y, q);
      // 中途失败直接返回，本层没有撤销已建分片。
      if (op_ret < 0) {
        ldpp_dout(this, 1) << "CreateTopic Action failed to create queue/shards for "
                              "persistent topics. error:"
                          << op_ret << dendl;
        return;
      }
    }
    ldpp_dout(this, 20) << "Successfully created " << dest.num_shards << " shards for topic: " << topic_name << dendl;
  // 只要旧目标需要队列就进入复用分支，未在此执行缩容或删除。
  } else if (already_persistent) {  // redundant call to CreateTopic
    //no resharding of existing topics for persistent bucket notifications
    // 复制旧队列名和分片数，避免新配置改变既有寻址。
    dest.persistent_queue = topic->dest.persistent_queue;
    dest.num_shards = topic->dest.num_shards;
    // 分片配置变化仅影响日志，不触发重分片。
    if(s->get_cct()->_conf.get_val<uint64_t>("rgw_bucket_persistent_notif_num_shards") != dest.num_shards) {
      ldpp_dout(this, 20) << "CreateTopic Action called for topic with existing shards, but num_shards in config is different. "
                            "Not resharding existing topic: " << topic_name << dendl;
    } else {
      ldpp_dout(this, 20) << "CreateTopic Action called for topic with existing. Not resharding existing topic: " << topic_name << dendl;
    }
  }
  // 转发成功后仍会继续执行本地主题写入。
  const RGWPubSub ps(driver, get_account_or_tenant(s->owner.id), *s->penv.site);
  // 将本次所有者、策略和目标一起提交给对应版本的主题存储。
  op_ret = ps.create_topic(this, topic_name, dest, topic_arn.to_string(),
                           opaque_data, s->owner.id, policy_text, y);
  // 元数据写失败不会回滚先前创建的队列。
  if (op_ret < 0) {
    ldpp_dout(this, 4) << "failed to create topic '" << topic_name << "', ret=" << op_ret << dendl;
    return;
  }
  ldpp_dout(this, 20) << "successfully created topic '" << topic_name << "'" << dendl;
}

// command (AWS compliant): 
// POST 
// Action=ListTopics
// 列出当前账户或租户的主题，非账户身份还需逐项过滤。
class RGWPSListTopicsOp : public RGWOp {
private:
  // 保存当前页可供响应编码的主题集合。
  rgw_pubsub_topics result;
  // 保留后端续列位置，权限过滤不会重新计算该值。
  std::string next_token;

public:
  // 账户列表权限在读取前一次检查，其他身份延后到结果过滤。
  int verify_permission(optional_yield) override {
    // account permissions are checked up front. for non-account users,
    // execute() instead checks permissions against each topic
    // 非账户用户暂时通过，仍须逐主题检查读取权限。
    if (!s->auth.identity->get_account()) {
      return 0;
    }
    // 以所属账户的根资源作为列表授权目标。
    const auto arn = rgw::account::root_arn(s->auth.identity->get_account()->id);
    // 缺少账户列表权限时拒绝整次操作。
    if (!verify_user_permission(this, s, arn, rgw::IAM::snsListTopics)) {
      return -ERR_AUTHORIZATION;
    }

    return 0;
  }
  // 读取列表前执行通用请求预处理。
  void pre_exec() override {
    rgw_bucket_object_pre_exec(s);
  }
  // 选择存储版本并过滤本页主题。
  void execute(optional_yield) override;

  // 标识主题列表请求。
  const char* name() const override { return "pubsub_topics_list"; }
  // 区分批量列举和单主题读取。
  RGWOpType get_type() override { return RGW_OP_PUBSUB_TOPICS_LIST; }
  // 列表按读操作检查访问掩码。
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }

  // 返回本页主题和后端提供的可选续列令牌。
  void send_response() override {
    // 将读取或传输检查的错误映射为协议状态。
    if (op_ret) {
      set_req_state_err(s, op_ret);
    }
    dump_errno(s);
    end_header(s, this, "application/xml");

    // 失败时不输出已读入内存的主题。
    if (op_ret < 0) {
      return;
    }

    const auto f = s->formatter;
    f->open_object_section_in_ns("ListTopicsResponse", RGW_REST_SNS_XMLNS);
    f->open_object_section("ListTopicsResult");
    encode_xml("Topics", result, f); 
    f->close_section(); // ListTopicsResult
    f->open_object_section("ResponseMetadata");
    encode_xml("RequestId", s->trans_id, f);
    f->close_section(); // ResponseMetadata
    // 仅后端提供非空位置时提示客户端继续列举。
    if (!next_token.empty()) {
      encode_xml("NextToken", next_token, f);
    }
    f->close_section(); // ListTopicsResponse
    rgw_flush_formatter_and_reset(s, f);
  }
};

// 先根据迁移状态选择列表来源，再检查传输条件和逐项可见性。
void RGWPSListTopicsOp::execute(optional_yield y) {
  // 客户端上次取得的令牌只传给新版列表接口。
  const std::string start_token = s->info.args.get("NextToken");

  // 用调用方所属账户或租户限定查询范围。
  const RGWPubSub ps(driver, get_account_or_tenant(s->owner.id), *s->penv.site);
  // 全部区域组支持新版且明确没有旧主题对象时才使用新版索引。
  if (rgw::all_zonegroups_support(*s->penv.site, rgw::zone_features::notification_v2) &&
      driver->stat_topics_v1(get_account_or_tenant(s->owner.id), null_yield, this) == -ENOENT) {
    // 单次向后端请求至多一百项，实际可见数还会受过滤影响。
    constexpr int max_items = 100;
    // 同时取得当前结果和后续起点。
    op_ret = ps.get_topics_v2(this, start_token, max_items, result, next_token, y);
  } else {
    // 旧格式或迁移状态不明确时读取旧集合，不使用分页令牌。
    op_ret = ps.get_topics_v1(this, result, y);
  }
  // if there are no topics it is not considered an error
  // 主题集合不存在等价于空列表。
  op_ret = op_ret == -ENOENT ? 0 : op_ret;
  // 其他读取错误阻止输出部分结果。
  if (op_ret < 0) {
    ldpp_dout(this, 1) << "failed to get topics, ret=" << op_ret << dendl;
    return;
  }
  // 逐项授权之前就检查整页，后续可能被过滤的主题也参与判断。
  if (topics_has_endpoint_secret(result) && !verify_transport_security(s->cct, *(s->info.env))) {
    s->err.message = "Topic contains secrets that must be transmitted over a secure transport";
    op_ret = -EPERM;
    return;
  }

  ldpp_dout(this, 20) << "successfully got topics" << dendl;

  // non-account users filter out topics they aren't permitted to see
  // 账户身份已通过根资源的列表检查，无需逐个主题再授权。
  if (s->auth.identity->get_account()) {
    return;
  }
  // 对非账户用户原地删去不可见条目，不补取下一页。
  for (auto it = result.topics.cbegin(); it != result.topics.cend();) {
    // 使用存储的标识构造每一项的鉴权目标。
    const auto arn = rgw::ARN::parse(it->second.arn);
    // 标识解析失败或没有读取属性权限时隐藏该项。
    if (!arn || !verify_topic_permission(this, s, it->second, *arn,
                                         rgw::IAM::snsGetTopicAttributes)) {
      // 先推进迭代器再删除旧位置，保留下次检查的有效位置。
      result.topics.erase(it++);
    } else {
      ++it;
    }
  }
}

// command (extension to AWS): 
// POST
// Action=GetTopic&TopicArn=<topic-arn>
// 扩展查询操作返回完整主题，读取与鉴权均在执行阶段之前完成。
class RGWPSGetTopicOp : public RGWOp {
 private:
  // 完整资源标识用于定位命名空间和检查权限。
  rgw::ARN topic_arn;
  // 资源段用作后端查找键。
  std::string topic_name;
  // 同一份读取结果用于授权与响应。
  rgw_pubsub_topic result;
  
  // 校验必填标识并分离主题名。
  int get_params() {
    auto arn = validate_topic_arn(s->info.args.get("TopicArn"), s->err.message);
    // 无法取得有效资源段时按参数错误返回。
    if (!arn) {
      return -EINVAL;
    }
    // 保留解析结果，后续不需要重复解析请求字符串。
    topic_arn = std::move(*arn);
    topic_name = topic_arn.resource;
    return 0;
  }

 public:
  // 按目标标识加载主题，先检查含凭据响应的传输条件。
  int init_processing(optional_yield y) override {
    // 参数解析失败时不访问主题存储。
    int ret = get_params();
    if (ret < 0) {
      return ret;
    }
    // 查询范围取自目标标识，允许后续按目标所有者判断访问权。
    const RGWPubSub ps(driver, topic_arn.account, *s->penv.site);
    // 只读取一次供后续阶段复用。
    ret = ps.get_topic(this, topic_name, result, y, nullptr);
    // 将后端缺失和其他读取错误分别处理。
    if (ret < 0) {
      ldpp_dout(this, 4) << "failed to get topic '" << topic_name << "', ret=" << ret << dendl;
      // 缺失主题映射为主题接口的未找到错误。
      if (ret == -ENOENT) {
        s->err.message = "No such TopicArn";
        return -ERR_NOT_FOUND; // return NotFound instead of NoSuchKey
      }
      return ret;
    }
    // 含敏感标记时要求请求传输环境允许返回凭据。
    if (topic_has_endpoint_secret(result) && !verify_transport_security(s->cct, *(s->info.env))) {
      s->err.message = "Topic contains secrets that must be transmitted over a secure transport";
      return -EPERM;
    }
    // 校验成功后继续通用初始化。
    return RGWOp::init_processing(y);
  }

  // 完整主题查询复用读取主题属性的权限动作。
  int verify_permission(optional_yield y) override {
    // 按已加载主题的策略与所有者检查调用身份。
    if (!verify_topic_permission(this, s, result, topic_arn,
                                 rgw::IAM::snsGetTopicAttributes)) {
      return -ERR_AUTHORIZATION;
    }
    return 0;
  }
  // 在响应前执行公共请求准备。
  void pre_exec() override {
    rgw_bucket_object_pre_exec(s);
  }
  // 主题已在初始化阶段加载，执行阶段不再查存储。
  void execute(optional_yield y) override;

  // 为扩展查询提供主题读取名称。
  const char* name() const override { return "pubsub_topic_get"; }
  // 与属性查询共享主题读取类型。
  RGWOpType get_type() override { return RGW_OP_PUBSUB_TOPIC_GET; }
  // 该请求只需读操作掩码。
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }

  // 成功时按完整主题结构输出扩展查询结果。
  void send_response() override {
    // 把初始化或授权错误写入请求状态。
    if (op_ret) {
      set_req_state_err(s, op_ret);
    }
    dump_errno(s);
    end_header(s, this, "application/xml");

    // 失败时不回显缓存中的目标信息。
    if (op_ret < 0) {
      return;
    }

    const auto f = s->formatter;
    f->open_object_section("GetTopicResponse");
    f->open_object_section("GetTopicResult");
    // 这里编码整个主题，区别于属性接口的键值输出。
    encode_xml("Topic", result, f); 
    f->close_section();
    f->open_object_section("ResponseMetadata");
    encode_xml("RequestId", s->trans_id, f);
    f->close_section();
    f->close_section();
    rgw_flush_formatter_and_reset(s, f);
  }
};

// 复用已完成授权的查询结果，此阶段仅记录成功。
void RGWPSGetTopicOp::execute(optional_yield y) {
  ldpp_dout(this, 4) << "successfully got topic '" << topic_name << "'" << dendl;
}

// command (AWS compliant): 
// POST
// Action=GetTopicAttributes&TopicArn=<topic-arn>
// 按 SNS 属性格式返回目标主题。
class RGWPSGetTopicAttributesOp : public RGWOp {
 private:
  // 保留请求指定的完整鉴权资源。
  rgw::ARN topic_arn;
  // 提取资源段供主题接口查找。
  std::string topic_name;
  // 缓存待检查并输出为属性的主题。
  rgw_pubsub_topic result;
  
  // 在读取属性之前拆分账户和主题名。
  int get_params() {
    auto arn = validate_topic_arn(s->info.args.get("TopicArn"), s->err.message);
    // 标识缺失或格式错误时停止初始化。
    if (!arn) {
      return -EINVAL;
    }
    topic_arn = std::move(*arn);
    // 后端用资源段而非完整标识作名称键。
    topic_name = topic_arn.resource;
    return 0;
  }

 public:
  // 属性查询在权限检查前加载策略和敏感标记。
  int init_processing(optional_yield y) override {
    // 先核实目标标识，失败时无需访问存储。
    int ret = get_params();
    if (ret < 0) {
      return ret;
    }
    // 以标识中的账户段选择目标主题集合。
    const RGWPubSub ps(driver, topic_arn.account, *s->penv.site);
    // 加载结果同时供授权和属性序列化使用。
    ret = ps.get_topic(this, topic_name, result, y, nullptr);
    // 读取失败保留后端错误，缺失时单独转换。
    if (ret < 0) {
      ldpp_dout(this, 4) << "failed to get topic '" << topic_name << "', ret=" << ret << dendl;
      // 将主题缺失映射到 SNS 的未找到响应。
      if (ret == -ENOENT) {
        s->err.message = "No such TopicArn";
        return -ERR_NOT_FOUND; // return NotFound instead of NoSuchKey
      }
      return ret;
    }
    // 属性可能包含推送凭据，输出前检查当前连接。
    if (topic_has_endpoint_secret(result) && !verify_transport_security(s->cct, *(s->info.env))) {
      s->err.message = "Topic contains secrets that must be transmitted over a secure transport";
      return -EPERM;
    }
    return 0;
  }

  // 使用主题资源策略检查读取属性动作。
  int verify_permission(optional_yield y) override {
    // 未获允许时返回主题接口的授权错误。
    if (!verify_topic_permission(this, s, result, topic_arn,
                                 rgw::IAM::snsGetTopicAttributes)) {
      return -ERR_AUTHORIZATION;
    }
    return 0;
  }
  // 沿用通用请求预处理以准备响应。
  void pre_exec() override {
    rgw_bucket_object_pre_exec(s);
  }
  // 执行阶段沿用初始化结果。
  void execute(optional_yield y) override;

  // 与完整主题查询共享操作名。
  const char* name() const override { return "pubsub_topic_get"; }
  // 框架将属性读取归入主题查询类型。
  RGWOpType get_type() override { return RGW_OP_PUBSUB_TOPIC_GET; }
  // 按只读访问检查操作掩码。
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }

  // 输出 SNS 属性集合及本次请求标识。
  void send_response() override {
    // 先把操作错误编码为协议状态。
    if (op_ret) {
      set_req_state_err(s, op_ret);
    }
    dump_errno(s);
    end_header(s, this, "application/xml");

    // 出错时不输出主题属性。
    if (op_ret < 0) {
      return;
    }

    const auto f = s->formatter;
    f->open_object_section_in_ns("GetTopicAttributesResponse", RGW_REST_SNS_XMLNS);
    f->open_object_section("GetTopicAttributesResult");
    // 将主题转换成 SNS 属性键值结构。
    result.dump_xml_as_attributes(f);
    f->close_section(); // GetTopicAttributesResult
    f->open_object_section("ResponseMetadata");
    encode_xml("RequestId", s->trans_id, f);
    f->close_section(); // ResponseMetadata
    f->close_section(); // GetTopicAttributesResponse
    rgw_flush_formatter_and_reset(s, f);
  }
};

// 已在初始化阶段读取属性，此处无需再次访问后端。
void RGWPSGetTopicAttributesOp::execute(optional_yield y) {
  ldpp_dout(this, 4) << "successfully got topic '" << topic_name << "'" << dendl;
}

// command (AWS compliant):
// POST
// Action=SetTopicAttributes&TopicArn=<topic-arn>&AttributeName=<attribute-name>&AttributeValue=<attribute-value>
// 修改单个属性，同时保留旧主题用于授权和队列变更判断。
class RGWPSSetTopicAttributesOp : public RGWOp {
 private:
  // 保存待转发的原始修改请求。
  bufferlist bl_post_body;
  // 指定目标账户及鉴权资源。
  rgw::ARN topic_arn;
  // 后端按资源段查找和覆盖主题。
  std::string topic_name;
  // 保留原始快照，映射新属性时不直接修改它。
  rgw_pubsub_topic result;
  // 透传数据默认继承旧值。
  std::string opaque_data;
  // 待写策略与鉴权使用的旧策略分开保存。
  std::string policy_text;
  // 修改后的目标决定是否增删持久队列。
  rgw_pubsub_dest dest;
  // 写回旧所有者，避免把权限受托人改成资源所有者。
  rgw_owner topic_owner;
  // 一次请求只选择一个属性分支。
  std::string attribute_name;

  // 先验证目标和属性名称，属性值按具体类型读取。
  int get_params() {
    auto arn = validate_topic_arn(s->info.args.get("TopicArn"), s->err.message);
    // 无有效主题标识时拒绝修改。
    if (!arn) {
      return -EINVAL;
    }
    topic_arn = std::move(*arn);
    // 保存主题键，供查找和重写复用。
    topic_name = topic_arn.resource;

    attribute_name = s->info.args.get("AttributeName");
    // 属性名称不可为空，属性值则可能用于清空旧值。
    if (attribute_name.empty()) {
      s->err.message = "Missing required element AttributeName";
      return -EINVAL;
    }
    return 0;
  }

  // 复制原配置后覆盖指定字段，形成一次完整主题写入。
  int map_attributes(const rgw_pubsub_topic& topic) {
    // update the default values that is stored in topic currently.
    // 未指定修改的透传数据、策略和目标沿用原值。
    opaque_data = topic.opaque_data;
    policy_text = topic.policy_text;
    dest = topic.dest;

    // 透传数据按原字符串替换。
    if (attribute_name == "OpaqueData") {
      opaque_data = s->info.args.get("AttributeValue");
    // 开关变化可能触发后续建队或删队。
    } else if (attribute_name == "persistent") {
      s->info.args.get_bool("AttributeValue", &dest.persistent, false);
    // 更新事件存活秒数，默认标记交由投递端解析。
    } else if (attribute_name == "time_to_live") {
      s->info.args.get_int("AttributeValue",
                           reinterpret_cast<int*>(&dest.time_to_live),
                           rgw::notify::DEFAULT_GLOBAL_VALUE);
    // 更新投递重试次数上限。
    } else if (attribute_name == "max_retries") {
      s->info.args.get_int("AttributeValue",
                           reinterpret_cast<int*>(&dest.max_retries),
                           rgw::notify::DEFAULT_GLOBAL_VALUE);
    // 更新两次投递之间的等待秒数。
    } else if (attribute_name == "retry_sleep_duration") {
      s->info.args.get_int("AttributeValue",
                           reinterpret_cast<int*>(&dest.retry_sleep_duration),
                           rgw::notify::DEFAULT_GLOBAL_VALUE);
    // 替换地址后需要重新校验端点信息。
    } else if (attribute_name == "push-endpoint") {
      dest.push_endpoint = s->info.args.get("AttributeValue");
      // 地址解析或凭据传输检查失败时放弃修改。
      if (!validate_and_update_endpoint_secret(dest, s->cct, s->info, s->err.message)) {
        return -EINVAL;
      }
    // 策略允许用空值清除。
    } else if (attribute_name == "Policy") {
      policy_text = s->info.args.get("AttributeValue");
      // 非空新策略必须先通过语法校验。
      if (!policy_text.empty() && !get_policy_from_text(s, policy_text)) {
        return -ERR_MALFORMED_DOC;
      }
    } else {
      // replace the push_endpoint_args if passed in SetAttribute.
      // 其余允许的传输选项保存在已有的端点参数串中。
      const auto replace_str = [&](const std::string& param,
                                   const std::string& val) {
        auto& push_endpoint_args = dest.push_endpoint_args;
        // 只编码新值，再与参数名组成替换片段。
        const std::string replaced_str = param + "=" + url_encode(val, true);
        // 按首次出现的子串定位，没有额外匹配键边界。
        const auto pos = push_endpoint_args.find(param);
        // 找不到参数名时在尾部追加并结束本次替换。
        if (pos == std::string::npos) {
          dest.push_endpoint_args.append("&" + replaced_str);
          return;
        }
        // 找到时以之后的分隔符或串尾作为替换终点。
        auto end_pos = dest.push_endpoint_args.find("&", pos);
        end_pos = end_pos == std::string::npos ? push_endpoint_args.length()
                                               : end_pos;
        // 保留下一项的分隔符及后续参数。
        push_endpoint_args.replace(pos, end_pos - pos, replaced_str);
      };
      // 限定可以通过单属性接口修改的传输选项。
      static constexpr std::initializer_list<const char*> args = {
          "verify-ssl",    "use-ssl",         "ca-location", "ca-cert", "amqp-ack-level",
          "amqp-exchange", "kafka-ack-level", "mechanism",   "cloudevents",
          "user-name",     "password",
          "ssl-certificate-location", "ssl-key-location", "ssl-key-password",
          "sasl-kerberos-service-name", "sasl-kerberos-principal", "sasl-kerberos-keytab"};
      // 仅接受列表中的确切属性名。
      if (std::find(args.begin(), args.end(), attribute_name) != args.end()) {
        // 此分支直接修改参数串，没有重新调用地址校验函数。
        replace_str(attribute_name, s->info.args.get("AttributeValue"));
        return 0;
      }
      // 未识别属性在写入前按参数错误拒绝。
      s->err.message = fmt::format("Invalid value for AttributeName '{}'",
                                   attribute_name);
      return -EINVAL;
    }
    return 0;
  }

 public:
  // 从分发器接管表单，保留转发所需的原始内容。
  explicit RGWPSSetTopicAttributesOp(bufferlist bl_post_body)
    : bl_post_body(std::move(bl_post_body)) {}

  // 加载修改前的主题并准备候选配置，存储写入留到授权之后。
  int init_processing(optional_yield y) override {
    // 目标和属性名都有效才能读取原配置。
    int ret = get_params();
    if (ret < 0) {
      return ret;
    }

    // 以请求中的目标账户限定主题查询。
    const RGWPubSub ps(driver, topic_arn.account, *s->penv.site);
    // 将当前主题保存为独立的授权快照。
    ret = ps.get_topic(this, topic_name, result, y, nullptr);
    // 读取失败时不以空配置创建主题。
    if (ret < 0) {
      ldpp_dout(this, 4) << "failed to get topic '" << topic_name
                         << "', ret=" << ret << dendl;
      // 主题不存在时返回协议规定的未找到错误。
      if (ret == -ENOENT) {
        s->err.message = "No such TopicArn";
        return -ERR_NOT_FOUND; // return NotFound instead of NoSuchKey
      }
      return ret;
    }
    // 更新保留原所有者，与发起修改的身份分开。
    topic_owner = result.owner;

    // 对原配置副本应用单个属性，任何校验失败都中止初始化。
    ret = map_attributes(result);
    if (ret < 0) {
      return ret;
    }

    // 准备好候选配置后执行通用初始化。
    return RGWOp::init_processing(y);
  }

  // 检查修改前的主题授权，防止待写策略参与本次判断。
  int verify_permission(optional_yield y) override {
    // 要求目标主题允许设置属性动作。
    if (!verify_topic_permission(this, s, result, topic_arn,
                                 rgw::IAM::snsSetTopicAttributes)) {
      return -ERR_AUTHORIZATION;
    }
    return 0;
  }

  // 写入前执行通用请求准备。
  void pre_exec() override { rgw_bucket_object_pre_exec(s); }
  // 按新旧目标差异调整队列后写回主题。
  void execute(optional_yield) override;

  // 标识主题属性更新请求。
  const char* name() const override { return "pubsub_topic_set"; }
  // 区分属性修改和主题创建。
  RGWOpType get_type() override { return RGW_OP_PUBSUB_TOPIC_SET; }
  // 修改配置按写操作检查掩码。
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }

  // 成功时只返回请求元数据，不回显新属性值。
  void send_response() override {
    // 队列变更或元数据写入错误先映射为协议状态。
    if (op_ret) {
      set_req_state_err(s, op_ret);
    }
    dump_errno(s);
    end_header(s, this, "application/xml");

    // 失败时省略成功响应体。
    if (op_ret < 0) {
      return;
    }

    const auto f = s->formatter;
    f->open_object_section_in_ns("SetTopicAttributesResponse", RGW_REST_SNS_XMLNS);
    f->open_object_section("ResponseMetadata");
    encode_xml("RequestId", s->trans_id, f);
    f->close_section();  // ResponseMetadata
    f->close_section();  // SetTopicAttributesResponse
    rgw_flush_formatter_and_reset(s, f);
  }
};

// 按旧目标和新目标是否需要队列决定增删，再保存完整配置。
void RGWPSSetTopicAttributesOp::execute(optional_yield y) {
  // 满足跨区转发条件时先执行主区修改。
  if (should_forward_request_to_master(s, driver)) {
    // 向主区传递原请求体和当前调用者身份。
    op_ret = rgw_forward_request_to_master(
        this, *s->penv.site, s->owner.id, &bl_post_body, nullptr, s->info, s->err, y);
    // 主区失败时不执行本地队列变更。
    if (op_ret < 0) {
      ldpp_dout(this, 4)
          << "SetTopicAttributes forward_request_to_master returned ret = "
          << op_ret << dendl;
      return;
    }
  }
  // don't add a persistent queue if we already have one
  // 旧快照决定原来是否需要持久化。
  const bool already_persistent = topic_needs_queue(result.dest);
  // 仅在首次需要队列时按当前配置创建分片。
  if (!already_persistent && topic_needs_queue(dest)) {
    // initialize the persistent queue's location, using ':' as the namespace
    // delimiter because its inclusion in a TopicName would break ARNs
    // 此处队列前缀取自目标账户，与调用者账户可能不同。
    dest.persistent_queue = string_cat_reserve(topic_arn.account, ":", topic_name);
    dest.num_shards = s->get_cct()->_conf.get_val<uint64_t>("rgw_bucket_persistent_notif_num_shards");
    // 配置零分片时至少创建一个。
    if (dest.num_shards == 0) {
      dest.num_shards = 1;
    }
    // 逐个枚举新目标的队列名。
    for(const auto& q: dest.get_shard_names()){
      // 调用驱动创建当前分片，成功后再处理下一片。
      op_ret = driver->add_persistent_topic(this, y, q);
      // 部分创建失败时退出，不回滚之前成功的分片。
      if (op_ret < 0) {
        ldpp_dout(this, 4)
            << "SetTopicAttributes Action failed to create queue for "
              "persistent topics. error:"
            << op_ret << dendl;
        return;
      }
    }
    ldpp_dout(this, 20) << "Successfully created " << dest.num_shards <<" shards for topic: " << topic_name << dendl;

  // 关闭持久化或清空地址都可能使旧队列失去用途。
  } else if (already_persistent && !topic_needs_queue(dest)) {
    // changing the persistent topic to non-persistent.
    // 使用修改前的布局枚举待删除队列。
    for(const auto& q: result.dest.get_shard_names()) {
      // 在写回新主题配置前移除旧分片。
      op_ret = driver->remove_persistent_topic(this, y, q);
      // 已不存在的分片按删除成功处理，其他错误中断后续删除。
      if (op_ret != -ENOENT && op_ret < 0) {
        ldpp_dout(this, 4) << "SetTopicAttributes Action failed to remove queue "
                              "for persistent topics. error:"
                          << op_ret << dendl;
        return;
      }
      // 清零的是待写配置，遍历仍使用原目标的分片列表。
      dest.num_shards = 0; // set to 0 to indicate no sharding
    }
    ldpp_dout(this, 20) << "Successfully removed " << result.dest.num_shards << " shards for topic: " << topic_name << dendl;
  }
  // 两边都需要队列时沿用原布局，直接进入主题写回。
  const RGWPubSub ps(driver, topic_arn.account, *s->penv.site);
  // 复用创建接口覆盖主题，保留先前记录的所有者。
  op_ret = ps.create_topic(this, topic_name, dest, topic_arn.to_string(),
                           opaque_data, topic_owner, policy_text, y);
  // 元数据写回失败不会撤销已经完成的队列增删。
  if (op_ret < 0) {
    ldpp_dout(this, 4) << "failed to SetAttributes for topic '" << topic_name
                       << "', ret=" << op_ret << dendl;
    return;
  }
  ldpp_dout(this, 20) << "successfully set the attributes for topic '"
                      << topic_name << "'" << dendl;
}

// command (AWS compliant): 
// POST
// Action=DeleteTopic&TopicArn=<topic-arn>
// 按目标资源删除主题，允许主题已缺失的请求重放。
class RGWPSDeleteTopicOp : public RGWOp {
  private:
  // 原始请求体供非主区转发删除动作。
  bufferlist bl_post_body;
  // 即使本地未找到主题，也保留完整标识作授权目标。
  rgw::ARN topic_arn;
  // 从资源段提取后端删除键。
  std::string topic_name;
  // 空值表示查找时主题已经不存在。
  std::optional<rgw_pubsub_topic> topic;
  
  // 校验删除目标并缓存资源段。
  int get_params() {
    auto arn = validate_topic_arn(s->info.args.get("TopicArn"), s->err.message);
    // 标识不合法不能当作目标已删除。
    if (!arn) {
      return -EINVAL;
    }
    topic_arn = std::move(*arn);
    // 取出目标名称供读写阶段共用。
    topic_name = topic_arn.resource;
    return 0;
  }

 public:
  // 接管分发器保存的原始删除表单。
  explicit RGWPSDeleteTopicOp(bufferlist bl_post_body)
    : bl_post_body(std::move(bl_post_body)) {}

  // 删除前尝试读取现有主题，为权限回退提供依据。
  int init_processing(optional_yield y) override {
    // 先校验请求，避免把空名称带入查找。
    int ret = get_params();
    if (ret < 0) {
      return ret;
    }

    // 根据目标标识选择账户或租户。
    const RGWPubSub ps(driver, topic_arn.account, *s->penv.site);
    rgw_pubsub_topic result;
    // 查询旧策略和所有者，后续执行仍可能遇到并发删除。
    ret = ps.get_topic(this, topic_name, result, y, nullptr);
    // 明确缺失时继续鉴权，以支持重复删除。
    if (ret == -ENOENT) {
      // leave topic empty
    // 其他读取错误不能当作已删除。
    } else if (ret < 0) {
      ldpp_dout(this, 4) << "failed to get topic '" << topic_name
                         << "', ret=" << ret << dendl;
      return ret;
    } else {
      // 保存找到的主题供资源授权。
      topic = std::move(result);
    }

    // 完成通用初始化后才进入权限检查。
    return RGWOp::init_processing(y);
  }

  // 即使主题已不存在也要检查调用身份的删除权限。
  int verify_permission(optional_yield y) override {
    // 有资源快照时按其中的策略和所有者鉴权。
    if (topic) {
      // consult topic policy for delete permission
      // 删除需要独立的删除主题动作。
      if (!verify_topic_permission(this, s, *topic, topic_arn,
                                   rgw::IAM::snsDeleteTopic)) {
        return -ERR_AUTHORIZATION;
      }
    } else {
      // if no topic policy exists, just check identity policies
      // account users require an Allow, non-account users just check for Deny
      // 无快照时账户身份必须得到明确允许。
      const bool mandatory_policy = !!s->auth.identity->get_account();
      // 仍然以请求给出的完整主题标识进行身份策略检查。
      if (!verify_user_permission(this, s, topic_arn,
                                  rgw::IAM::snsDeleteTopic,
                                  mandatory_policy)) {
        return -ERR_AUTHORIZATION;
      }
    }
    return 0;
  }

  // 在删除前完成通用请求预处理。
  void pre_exec() override {
    rgw_bucket_object_pre_exec(s);
  }
  // 转发后按本地快照决定是否需要清理。
  void execute(optional_yield y) override;

  // 为删除主题提供独立操作名。
  const char* name() const override { return "pubsub_topic_delete"; }
  // 使用主题删除类型参与框架分发。
  RGWOpType get_type() override { return RGW_OP_PUBSUB_TOPIC_DELETE; }
  // 删除操作使用独立于普通写入的掩码。
  uint32_t op_mask() override { return RGW_OP_TYPE_DELETE; }

  // 删除成功时只回送请求标识。
  void send_response() override {
    // 将主区或本地删除错误转换为请求状态。
    if (op_ret) {
      set_req_state_err(s, op_ret);
    }
    dump_errno(s);
    end_header(s, this, "application/xml");

    // 删除失败时不再生成成功响应。
    if (op_ret < 0) {
      return;
    }

    const auto f = s->formatter;
    f->open_object_section_in_ns("DeleteTopicResponse", RGW_REST_SNS_XMLNS);
    f->open_object_section("ResponseMetadata");
    encode_xml("RequestId", s->trans_id, f);
    f->close_section(); // ResponseMetadata
    f->close_section(); // DeleteTopicResponse
    rgw_flush_formatter_and_reset(s, f);
  }
};

// 先处理跨区转发，再将本地目标缺失归并为成功。
void RGWPSDeleteTopicOp::execute(optional_yield y) {
  // 即使本地没有主题，符合条件时也仍需转发。
  if (should_forward_request_to_master(s, driver)) {
    // 保留请求者身份和原始删除参数。
    op_ret = rgw_forward_request_to_master(
        this, *s->penv.site, s->owner.id, &bl_post_body, nullptr, s->info, s->err, y);

    // 转发失败时不能按本地缺失返回成功。
    if (op_ret < 0) {
      ldpp_dout(this, 1)
          << "DeleteTopic forward_request_to_master returned ret = " << op_ret
          << dendl;
      return;
    }
  }

  // 查找时已不存在则无需本地清理。
  if (!topic) {
    return;
  }

  // 以目标账户为范围打开主题存储。
  const RGWPubSub ps(driver, topic_arn.account, *s->penv.site);
  // 下层按存储版本清理相应持久队列和主题元数据。
  op_ret = ps.remove_topic(this, topic_name, y);
  // 除并发删除造成的缺失外，其他失败保留给响应。
  if (op_ret < 0 && op_ret != -ENOENT) {
    ldpp_dout(this, 4) << "failed to remove topic '" << topic_name << ", ret=" << op_ret << dendl;
    return;
  }
  ldpp_dout(this, 4) << "successfully removed topic '" << topic_name << "'" << dendl;

  // 将执行期间发现的缺失也转换为成功。
  if (op_ret == -ENOENT) {
    // its not an error if no topics exist, just a no-op
    op_ret = 0;
  }
}

// 工厂按值接收请求体，写操作可继续移交缓冲区。
using op_generator = RGWOp*(*)(bufferlist);
// 路由探测与实际分派共用动作表，读操作无需保留转发载荷。
static const std::unordered_map<std::string, op_generator> op_generators = {
    {"CreateTopic", [](bufferlist bl) -> RGWOp* { return new RGWPSCreateTopicOp(std::move(bl)); }},
    {"DeleteTopic", [](bufferlist bl) -> RGWOp* { return new RGWPSDeleteTopicOp(std::move(bl)); }},
    {"ListTopics", [](bufferlist bl) -> RGWOp* { return new RGWPSListTopicsOp; }},
    {"GetTopic", [](bufferlist bl) -> RGWOp* { return new RGWPSGetTopicOp; }},
    {"GetTopicAttributes",
     [](bufferlist bl) -> RGWOp* { return new RGWPSGetTopicAttributesOp; }},
    {"SetTopicAttributes",
     [](bufferlist bl) -> RGWOp* { return new RGWPSSetTopicAttributesOp(std::move(bl)); }}};

// 根据请求参数判断动作是否由主题接口实现。
bool RGWHandler_REST_PSTopic_AWS::action_exists(const req_info& info)
{
  // 请求没有动作字段时交由其他路由判断。
  if (info.args.exists("Action")) {
    const std::string action_name = info.args.get("Action");
    // 只认表中登记的确切名称。
    return op_generators.contains(action_name);
  }
  return false;
}
// 让持有完整请求状态的入口复用参数级判断。
bool RGWHandler_REST_PSTopic_AWS::action_exists(const req_state* s)
{
  return action_exists(s->info);
}

// 设置主题协议上下文，再把已读取的表单交给目标操作。
RGWOp *RGWHandler_REST_PSTopic_AWS::op_post()
{
  // 主题请求使用 SNS 方言，同时设置此处共用的协议标志。
  s->dialect = "sns";
  s->prot_flags = RGW_REST_STS;

  // 有动作参数才查找构造函数。
  if (s->info.args.exists("Action")) {
    const std::string action_name = s->info.args.get("Action");
    const auto action_it = op_generators.find(action_name);
    // 找到工厂后只移交一次请求体。
    if (action_it != op_generators.end()) {
      return action_it->second(std::move(bl_post_body));
    }
    ldpp_dout(s, 10) << "unknown action '" << action_name << "' for Topic handler" << dendl;
  } else {
    ldpp_dout(s, 10) << "missing action argument in Topic handler" << dendl;
  }
  // 参数缺失或动作未知时不给框架返回操作对象。
  return nullptr;
}

// 先复用 S3 认证策略，再施加主题接口的非匿名要求。
int RGWHandler_REST_PSTopic_AWS::authorize(const DoutPrefixProvider* dpp, optional_yield y) {
  // 将策略注册表、驱动和请求上下文交给认证实现。
  const auto rc = RGW_Auth_S3::authorize(dpp, driver, auth_registry, s, y);
  // 认证失败原样返回，避免访问尚未建立的身份。
  if (rc < 0) {
    return rc;
  }
  // 即使认证路径接受匿名身份，主题动作仍拒绝该请求。
  if (s->auth.identity->is_anonymous()) {
    ldpp_dout(dpp, 1) << "anonymous user not allowed in topic operations" << dendl;
    return -ERR_INVALID_REQUEST;
  }
  return 0;
}

// 旧版删除分两步，先解除桶绑定，再清理自动生成的主题。
int remove_notification_by_topic(const DoutPrefixProvider *dpp, const std::string& topic_name, const RGWPubSub::Bucket& b, optional_yield y, const RGWPubSub& ps) {
  // 按内部主题名移除对应通知配置。
  int op_ret = b.remove_notification(dpp, topic_name, y);
  // 解除绑定失败只记录日志，仍会尝试删除主题。
  if (op_ret < 0) {
    ldpp_dout(dpp, 1) << "failed to remove notification of topic '" << topic_name << "', ret=" << op_ret << dendl;
  }
  // 第二步覆盖前一步的返回码，调用方只收到主题删除结果。
  op_ret = ps.remove_topic(dpp, topic_name, y);
  if (op_ret < 0) {
    ldpp_dout(dpp, 1) << "failed to remove auto-generated topic '" << topic_name << "', ret=" << op_ret << dendl;
  }
  return op_ret;
}

// 按已读出的旧版桶主题集合逐个清理通知。
int delete_all_notifications(const DoutPrefixProvider *dpp, const rgw_pubsub_bucket_topics& bucket_topics, const RGWPubSub::Bucket& b, optional_yield y, const RGWPubSub& ps) {
  // delete all notifications of on a bucket
  // 遍历快照中的内部主题名，逐项修改后端。
  for (const auto& topic : bucket_topics.topics) {
    // 每一项都需要清理桶关联及自动生成的主题。
    const auto op_ret = remove_notification_by_topic(dpp, topic.first, b, y, ps);
    // 遇到辅助函数返回的首个错误即停止，已删除项不恢复。
    if (op_ret < 0) {
      return op_ret;
    }
  }
  return 0;
}

// command (S3 compliant): PUT /<bucket name>?notification
// a "notification" and a subscription will be auto-generated
// actual configuration is XML encoded in the body of the message
// 处理桶通知配置文档，在写入前解析并授权所有引用的主题。
class RGWPSCreateNotifOp : public RGWDefaultResponseOp {
  // 保存原始 XML，跨区转发时无需从解析结果重建请求。
  bufferlist data;
  // 保存按文档顺序解析的通知、事件和过滤条件。
  rgw_pubsub_s3_notifications configurations;
  // 按完整主题标识去重，同一请求的多条规则共享主题快照。
  std::map<rgw::ARN, rgw_pubsub_topic> topics;

  // 写配置要求指定桶并携带无值的通知子资源。
  int verify_params() override {
    bool exists;
    // 同时取得参数值和存在位，区分缺失与合法空值。
    const auto no_value = s->info.args.get("notification", &exists);
    // 缺少子资源时不能解释成清空配置。
    if (!exists) {
      s->err.message = "Missing required parameter 'notification'";
      return -EINVAL;
    } 
    // 写请求的通知标识应来自文档，不能放在查询参数中。
    if (no_value.length() > 0) {
      s->err.message = "Parameter 'notification' should not have any value";
      return -EINVAL;
    }
    // 没有桶名就无法确定配置归属。
    if (s->bucket_name.empty()) {
      s->err.message = "Missing required bucket name";
      return -EINVAL;
    }
    return 0;
  }

  // 有界读取请求体并解码必需的通知配置根元素。
  int get_params_from_body(rgw_pubsub_s3_notifications& configurations) {
    // 按网关设定的参数字节上限读取。
    const auto max_size = s->cct->_conf->rgw_max_put_param_size;
    int r;
    // 禁用分块输入，保留读取结果供可能的转发使用。
    std::tie(r, data) = read_all_input(s, max_size, false);

    // 读取失败直接传回原错误，尚未进入文档校验。
    if (r < 0) {
      ldpp_dout(this, 4) << "failed to read XML payload" << dendl;
      return r;
    }
    // 空请求体无效，清空配置需要有效的空根元素。
    if (data.length() == 0) {
      ldpp_dout(this, 4) << "XML payload missing" << dendl;
      return -EINVAL;
    }

    RGWXMLDecoder::XMLParser parser;

    // 解析器初始化失败按参数错误处理。
    if (!parser.init()){
      ldpp_dout(this, 4) << "failed to initialize XML parser" << dendl;
      return -EINVAL;
    }
    // 将完整载荷作为最后一段解析，语法失败返回 XML 格式错误。
    if (!parser.parse(data.c_str(), data.length(), 1)) {
      ldpp_dout(this, 4) << "failed to parse XML payload" << dendl;
      return -ERR_MALFORMED_XML;
    }
    try {
      // NotificationConfigurations is mandatory
      // It can be empty which means we delete all the notifications
      // 强制要求根元素存在，内部规则列表允许为空。
      RGWXMLDecoder::decode_xml("NotificationConfiguration", configurations, &parser, true);
    // 结构解码失败将具体原因写入请求错误信息。
    } catch (const RGWXMLDecoder::err& err) {
      s->err.message = err.what();
      return -ERR_MALFORMED_XML;
    }
    return 0;
  }
public:
  // 预读文档涉及的主题元数据。
  int init_processing(optional_yield y) override;
  // 同时要求桶配置写权限与目标主题发布权限。
  int verify_permission(optional_yield y) override;

  // 进入写阶段前完成公共请求准备。
  void pre_exec() override {
    rgw_bucket_object_pre_exec(s);
  }

  // 标识桶通知配置写入。
  const char* name() const override { return "pubsub_notification_create_s3"; }
  // 规范名称按实际请求方法区分读写。
  std::string canonical_name() const override { return fmt::format("REST.{}.NOTIFICATION", s->info.method); }
  // 归入桶通知创建操作类型。
  RGWOpType get_type() override { return RGW_OP_PUBSUB_NOTIF_CREATE; }
  // 写入配置需要写类掩码。
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }

  // 根据站点特性选择旧主题对象或新版桶属性。
  void execute(optional_yield) override;
  // 新版通过桶属性保存通知，并维护主题反向映射。
  void execute_v2(optional_yield);
};

// 先检查请求和每条通知，再按不同的主题标识预取授权材料。
int RGWPSCreateNotifOp::init_processing(optional_yield y)
{
  // 先验证桶和子资源，避免为无效请求读取正文。
  int ret = verify_params();
  // 查询参数错误直接终止本次初始化。
  if (ret < 0) {
    return ret;
  }

  // 解码后的列表供后续鉴权和执行共同使用。
  ret = get_params_from_body(configurations);
  // 请求体读取或解析失败时不再查找主题。
  if (ret < 0) {
    return ret;
  }


  // 按文档顺序逐条校验，空列表无需加载任何主题。
  for (const auto& c : configurations.list) {
    const auto& notif_name = c.id;
    // 通知标识将参与内部键构造，不能为空。
    if (notif_name.empty()) {
      s->err.message = "Missing required element Id";
      return -EINVAL;
    }
    // 每条通知都必须给出目标主题。
    if (c.topic_arn.empty()) {
      s->err.message = "Missing required element Topic";
      return -EINVAL;
    }

    // 将主题标识拆分为账户和资源名等部分。
    const auto arn = rgw::ARN::parse(c.topic_arn);
    // 解析失败或没有资源段时无法定位目标。
    if (!arn || arn->resource.empty()) {
      s->err.message = "Invalid Topic ARN";
      return -EINVAL;
    }
    const auto& topic_name = arn->resource;

    // 任何一个未知事件都会拒绝整份配置。
    if (std::find(c.events.begin(), c.events.end(), rgw::notify::UnknownEvent) != c.events.end()) {
      s->err.message = "Unknown Event type: " + notif_name;
      return -EINVAL;
    }

    // load topic metadata if we haven't already
    // 以完整标识尝试建立缓存项，避免只按名称合并跨账户主题。
    auto insert = topics.emplace(std::piecewise_construct,
                                 std::forward_as_tuple(*arn),
                                 std::forward_as_tuple());
    // 仅首次看到该目标时读取元数据。
    if (insert.second) {
      rgw_pubsub_topic& topic_info = insert.first->second;
      // 在目标标识指明的账户下读取，允许与桶所属账户不同。
      const RGWPubSub ps(driver, arn->account, *s->penv.site);
      // 将读取结果直接填入缓存供鉴权和写入复用。
      ret = ps.get_topic(this, topic_name, topic_info, y, nullptr);
      // 任一目标不可读就终止初始化，此时还没有写入桶配置。
      if (ret < 0) {
        ldpp_dout(this, 4) << "failed to get topic '" << topic_name << "', ret=" << ret << dendl;
        return ret;
      }
    }
  }

  // 全部引用均已解析后再进入基类初始化。
  return RGWOp::init_processing(y);
}

// 桶配置权限和每个目标的发布权限必须同时成立。
int RGWPSCreateNotifOp::verify_permission(optional_yield y) {
  // require s3:PutBucketNotification permission for the bucket
  // 先检查对当前桶写入通知配置的权限。
  if (!verify_bucket_permission(this, s, rgw::IAM::s3PutBucketNotification)) {
    return -EACCES;
  }

  // require sns:Publish permission for each topic
  // 按去重后的目标逐一鉴权，清空配置时集合为空。
  for (const auto& [arn, topic] : topics) {
    // 任一主题不允许发布都拒绝整个写请求。
    if (!verify_topic_permission(this, s, topic, arn, rgw::IAM::snsPublish)) {
      return -EACCES;
    }
  }
  return 0;
}

// 先按站点条件转发，再选择本地通知存储格式。
void RGWPSCreateNotifOp::execute(optional_yield y) {
  // 非主区且所有区域组均支持新版时先联系主区。
  if (should_forward_request_to_master(s, driver)) {
    // 原始 XML 包含全部规则和过滤器，按原请求转交。
    op_ret = rgw_forward_request_to_master(
        this, *s->penv.site, s->owner.id, &data, nullptr, s->info, s->err, y);
    // 转发失败阻止本地写入。
    if (op_ret < 0) {
      ldpp_dout(this, 4) << "CreateBucketNotification "
                            "forward_request_to_master returned ret = "
                         << op_ret << dendl;
      return;
    }
  }

  // 转发成功仍需在本地执行新版写入。
  if (rgw::all_zonegroups_support(*s->penv.site, rgw::zone_features::notification_v2)) {
    return execute_v2(y);
  }

  // 旧格式在请求所有者的命名空间内管理内部主题。
  const RGWPubSub ps(driver, get_account_or_tenant(s->owner.id), *s->penv.site);
  // 将主题服务与当前桶绑定，供读写旧版通知对象。
  const RGWPubSub::Bucket b(ps, s->bucket.get());

  // 空规则列表表示清空整桶旧配置。
  if(configurations.list.empty()) {
    // get all topics on a bucket
    rgw_pubsub_bucket_topics bucket_topics;
    // 清理前先取得桶中全部内部主题名。
    op_ret = b.get_topics(this, bucket_topics, y);
    // 读取失败时没有可靠的删除范围，直接返回。
    if (op_ret < 0) {
      ldpp_dout(this, 4) << "failed to get list of topics from bucket '" << s->bucket_name << "', ret=" << op_ret << dendl;
      return;
    }

    // 逐条解除关联并清理内部主题，保留辅助函数的结果。
    op_ret = delete_all_notifications(this, bucket_topics, b, y, ps);
    return;
  }

  // 旧格式逐条提交，后续失败不会回滚前面已成功的通知。
  for (const auto& c : configurations.list) {
    const auto& notif_name = c.id;

    // 从已校验的标识再次取出主题名。
    const auto arn = rgw::ARN::parse(c.topic_arn);
    // 此处再次解析失败只跳过本条。
    if (!arn) { // already validated above
      continue;
    }
    const auto& topic_name = arn->resource;

    // 使用初始化阶段已读取并通过鉴权的快照。
    auto t = topics.find(*arn);
    // 找不到对应缓存时跳过，不在写阶段临时补读。
    if (t == topics.end()) {
      continue;
    }
    auto& topic_info = t->second;

    // make sure that full topic configuration match
    // TODO: use ARN match function
    
    // create unique topic name. this has 2 reasons:
    // (1) topics cannot be shared between different S3 notifications because they hold the filter information
    // (2) make topic cleanup easier, when notification is removed
    // 将主题名与通知标识组合为该规则的内部主题名。
    const auto unique_topic_name = topic_to_unique(topic_name, notif_name);
    // generate the internal topic. destination is stored here for the "push-only" case
    // when no subscription exists
    // ARN is cached to make the "GET" method faster
    // 复制目标、原始标识和策略，以请求所有者创建内部主题。
    op_ret = ps.create_topic(this, unique_topic_name, topic_info.dest,
                             topic_info.arn, topic_info.opaque_data,
                             s->owner.id, topic_info.policy_text, y);
    // 创建失败时不再写桶关联。
    if (op_ret < 0) {
      ldpp_dout(this, 1) << "failed to auto-generate unique topic '" << unique_topic_name << 
        "', ret=" << op_ret << dendl;
      return;
    }
    ldpp_dout(this, 20) << "successfully auto-generated unique topic '" << unique_topic_name << "'" << dendl;
    // generate the notification
    rgw::notify::EventTypeList events;
    // 将事件集合、过滤器和外部通知标识绑定到内部主题。
    op_ret = b.create_notification(this, unique_topic_name, c.events, std::make_optional(c.filter), notif_name, y);
    // 绑定失败时保留原错误并尝试回滚当前内部主题。
    if (op_ret < 0) {
      ldpp_dout(this, 1) << "failed to auto-generate notification for unique topic '" << unique_topic_name <<
        "', ret=" << op_ret << dendl;
      // rollback generated topic (ignore return value)
      // 清理结果不覆盖绑定错误，也不撤销前面成功的规则。
      ps.remove_topic(this, unique_topic_name, y);
      return;
    }
    ldpp_dout(this, 20) << "successfully auto-generated notification for unique topic '" << unique_topic_name << "'" << dendl;
  }
}

// 新版先合并桶通知属性，提交成功后再维护主题到桶的映射。
void RGWPSCreateNotifOp::execute_v2(optional_yield y) {
  // 只有旧主题对象明确不存在才允许写入，迁移中或探测错误均要求稍后重试。
  if (const auto ret = driver->stat_topics_v1(s->bucket_tenant, y, this); ret != -ENOENT) {
    ldpp_dout(this, 1) << "WARNING: " << (ret == 0 ? "topic migration in process" : "cannot determine topic migration status. ret = " + std::to_string(ret))
      << ". please try again later" << dendl; 
    op_ret = -ERR_SERVICE_UNAVAILABLE;
    return;
  }
  // 桶写返回取消错误时可刷新桶信息并重做闭包，最多再试十五轮。
  op_ret = retry_raced_bucket_write(this, s->bucket.get(), [this, y] {
    // 有效空文档走删除全部通知的路径。
    if (configurations.list.empty()) {
      // 空标识让删除函数清除配置属性并尝试移除反向映射。
      return remove_notification_v2(this, driver, s->bucket.get(),
                                    /*delete all notif=true*/"", y);
    }
    rgw_pubsub_bucket_topics bucket_topics;
    // 每轮重试重新从桶属性解码现有规则，避免沿用上次合并结果。
    int ret = get_bucket_notifications(this, s->bucket.get(), bucket_topics);
    // 旧属性读取失败时不以空集合覆盖已有配置。
    if (ret < 0) {
      ldpp_dout(this, 1)
            << "failed to load existing bucket notification on bucket: "
              << s->bucket << ", ret = " << ret << dendl;
      return ret;
    }
    // 在已读取的集合上逐条合并，请求未涉及的其他键仍保留。
    for (const auto &c : configurations.list) {
      const auto &notif_name = c.id;

      // 从已验证的主题标识恢复本条规则的缓存键。
      const auto arn = rgw::ARN::parse(c.topic_arn);
      // 不能重新解析时跳过当前配置。
      if (!arn) { // already validated above
        continue;
      }
      const auto &topic_name = arn->resource;

      // 重试沿用初始化时预取的主题快照。
      auto t = topics.find(*arn);
      // 缓存缺项时不写入该规则。
      if (t == topics.end()) {
        continue;
      }
      auto &topic_info = t->second;

      // 同一组合键覆盖已有规则，其他键不受影响。
      auto &topic_filter =
        bucket_topics.topics[topic_to_unique(topic_name, notif_name)];
      // 同时保存目标快照、事件集合、通知标识和匹配条件。
      topic_filter.topic = topic_info;
      topic_filter.events = c.events;
      topic_filter.s3_id = notif_name;
      topic_filter.s3_filter = c.filter;
    }
    // finally store all the bucket notifications as attr.
    bufferlist bl;
    // 将合并后的整份通知配置编码为一个属性值。
    bucket_topics.encode(bl);
    rgw::sal::Attrs &attrs = s->bucket->get_attrs();
    // 替换内存中的通知属性，仍需提交给桶存储。
    attrs[RGW_ATTR_BUCKET_NOTIFICATION] = std::move(bl);
    // 返回写入结果给重试器，由它判断是否刷新后重做。
    return s->bucket->merge_and_store_attrs(this, attrs, y);
  }, y);

  // 桶写最终失败时不再添加反向映射。
  if (op_ret < 0) {
    ldpp_dout(this, 4)
        << "Failed to store RGW_ATTR_BUCKET_NOTIFICATION on bucket="
        << s->bucket->get_name() << " returned err= " << op_ret << dendl;
    return;
  }
  // 每个不同主题只更新一次映射，空配置时此循环为空。
  for (const auto& [_, topic] : topics) {
    // 以租户和桶名组成映射值，布尔参数指定添加关联。
    const auto ret = driver->update_bucket_topic_mapping(
        topic,
        rgw_make_bucket_entry_name(s->bucket->get_tenant(), s->bucket->get_name()),
        /*add_mapping=*/true, y, this);
    // 映射失败仅记日志，不改写已成功的桶属性操作返回码。
    if (ret < 0) {
      ldpp_dout(this, 4) << "Failed to remove topic mapping on bucket="
                         << s->bucket->get_name() << " ret= " << ret << dendl;
      // error should be reported ??
      // op_ret = ret;
    }
  }
  ldpp_dout(this, 20) << "successfully created bucket notification for bucket: "
                      << s->bucket->get_name() << dendl;
}

// command (extension to S3): DELETE /bucket?notification[=<notification-id>]
// 删除指定通知或整桶配置，根据站点能力选择清理方式。
class RGWPSDeleteNotifOp : public RGWDefaultResponseOp {
  // 空标识代表全部通知，非空标识用于单项查找。
  std::string notif_name;
  // 删除允许子资源带值，但必须明确给出子资源和桶名。
  int get_params() {
    bool exists;
    // 同时读取通知标识和参数是否存在。
    notif_name = s->info.args.get("notification", &exists);
    // 缺失参数时拒绝，避免误入整桶清理。
    if (!exists) {
      s->err.message = "Missing required parameter 'notification'";
      return -EINVAL;
    } 
    // 删除不能脱离具体桶执行。
    if (s->bucket_name.empty()) {
      s->err.message = "Missing required bucket name";
      return -EINVAL;
    }
    return 0;
  }
  // 新版通过桶属性定位并删除规则。
  void execute_v2(optional_yield y);

 public:
  // 执行鉴权前确定删除范围。
  int init_processing(optional_yield y) override;
  // 删除与设置通知使用同一个桶权限动作。
  int verify_permission(optional_yield y) override;

  // 清理前执行通用请求准备。
  void pre_exec() override {
    rgw_bucket_object_pre_exec(s);
  }
  
  // 标识桶通知删除请求。
  const char* name() const override { return "pubsub_notification_delete_s3"; }
  // 用请求方法构造通知操作规范名。
  std::string canonical_name() const override { return fmt::format("REST.{}.NOTIFICATION", s->info.method); }
  // 框架按通知删除类型区分此操作。
  RGWOpType get_type() override { return RGW_OP_PUBSUB_NOTIF_DELETE; }
  // 操作掩码使用删除类别。
  uint32_t op_mask() override { return RGW_OP_TYPE_DELETE; }

  // 必要时先转发，再按存储版本清理。
  void execute(optional_yield y) override;
};

// 在通用初始化前确认桶与可选通知标识。
int RGWPSDeleteNotifOp::init_processing(optional_yield y)
{
  // 解析出的空值和具体标识决定后续删除范围。
  int ret = get_params();
  // 参数不完整时不进入删除流程。
  if (ret < 0) {
    return ret;
  }
  // 参数有效后继续公共初始化。
  return RGWOp::init_processing(y);
}

// 删除通知属于修改桶通知配置的权限范围。
int RGWPSDeleteNotifOp::verify_permission(optional_yield y) {
  // 即使只删一条也需要桶通知写权限。
  if (!verify_bucket_permission(this, s, rgw::IAM::s3PutBucketNotification)) {
    return -EACCES;
  }

  return 0;
}

// 删除先遵守元数据主区转发规则，再处理本地绑定。
void RGWPSDeleteNotifOp::execute(optional_yield y) {
  // 仅满足跨区转发条件时构造空正文。
  if (should_forward_request_to_master(s, driver)) {
    bufferlist indata;
    // 删除范围在查询参数中，通过请求信息传给主区。
    op_ret = rgw_forward_request_to_master(
        this, *s->penv.site, s->owner.id, &indata, nullptr, s->info, s->err, y);
    // 主区处理失败就中止本地清理。
    if (op_ret < 0) {
      ldpp_dout(this, 4) << "DeleteBucketNotification "
                            "forward_request_to_master returned error ret= "
                         << op_ret << dendl;
      return;
    }
  }

  // 全部区域组支持新版时转入桶属性删除路径。
  if (rgw::all_zonegroups_support(*s->penv.site, rgw::zone_features::notification_v2)) {
    return execute_v2(y);
  }

  // 旧格式仍在请求所有者范围内查找内部主题。
  const RGWPubSub ps(driver, get_account_or_tenant(s->owner.id), *s->penv.site);
  // 绑定当前桶以读出它的通知关联。
  const RGWPubSub::Bucket b(ps, s->bucket.get());

  // get all topics on a bucket
  rgw_pubsub_bucket_topics bucket_topics;
  // 旧格式需要先把外部标识映射回内部主题名。
  op_ret = b.get_topics(this, bucket_topics, y);
  // 获取关联失败时不能推断通知已经删除。
  if (op_ret < 0) {
    ldpp_dout(this, 4) << "failed to get list of topics from bucket '" << s->bucket_name << "', ret=" << op_ret << dendl;
    return;
  }

  // 非空参数只删除对应的单条配置。
  if (!notif_name.empty()) {
    // delete a specific notification
    // 按外部通知标识查找自动生成的主题。
    const auto unique_topic = find_unique_topic(bucket_topics, notif_name);
    // 匹配时用内部名称移除绑定和主题。
    if (unique_topic) {
      const auto unique_topic_name = unique_topic->topic.name;
      // 保留两步清理函数返回的最终结果。
      op_ret = remove_notification_by_topic(this, unique_topic_name, b, y, ps);
      return;
    }
    // notification to be removed is not found - considered success
    ldpp_dout(this, 20) << "notification '" << notif_name << "' already removed" << dendl;
    // 未匹配到标识时沿用成功结果，支持重复删除。
    return;
  }

  // 参数值为空则按快照清理所有通知。
  op_ret = delete_all_notifications(this, bucket_topics, b, y, ps);
}

// 新版删除在迁移检查通过后直接调用桶属性清理函数。
void RGWPSDeleteNotifOp::execute_v2(optional_yield y) {
  // 探测到旧主题对象或无法确认迁移状态时暂拒删除。
  if (const auto ret = driver->stat_topics_v1(s->bucket_tenant, y, this); ret != -ENOENT) {
    ldpp_dout(this, 4) << "WARNING: " << (ret == 0 ? "topic migration in process" : "cannot determine topic migration status. ret = " + std::to_string(ret))
      << ". please try again later" << dendl; 
    op_ret = -ERR_SERVICE_UNAVAILABLE;
    return;
  }

  // 空标识清空全部，单项不存在时下层也按成功处理。
  op_ret = remove_notification_v2(this, driver, s->bucket.get(), notif_name, y);
}

// command (S3 compliant): GET /bucket?notification[=<notification-id>]
// 查询一个通知标识或列出桶内全部 S3 通知。
class RGWPSListNotifsOp : public RGWOp {
  // 仅保存转换后要输出的配置，不直接暴露内部主题集合。
  rgw_pubsub_s3_notifications notifications;

  // 读取查询范围，空标识代表列出全部。
  int get_params(std::string& notif_name) const {
    bool exists;
    // 分开保留子资源存在位与查询值。
    notif_name = s->info.args.get("notification", &exists);
    // 缺少子资源不能视为请求全部通知。
    if (!exists) {
      s->err.message = "Missing required parameter 'notification'";
      return -EINVAL;
    } 
    // 未指定桶时没有可查询的通知集合。
    if (s->bucket_name.empty()) {
      s->err.message = "Missing required bucket name";
      return -EINVAL;
    }
    return 0;
  }

public:
  // 读取配置需要桶通知查询权限。
  int verify_permission(optional_yield y) override;

  // 读取前执行公共请求准备。
  void pre_exec() override {
    rgw_bucket_object_pre_exec(s);
  }

  // 标识 S3 桶通知查询。
  const char* name() const override { return "pubsub_notifications_get_s3"; }
  // 规范名称包含实际查询方法。
  std::string canonical_name() const override { return fmt::format("REST.{}.NOTIFICATION", s->info.method); }
  // 单项和列表查询使用同一操作类型。
  RGWOpType get_type() override { return RGW_OP_PUBSUB_NOTIF_LIST; }
  // 查询通知配置按读权限掩码执行。
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }

  // 从适用的存储格式装配响应列表。
  void execute(optional_yield y) override;
  // 成功时编码通知文档，失败时只发送错误响应。
  void send_response() override {
    // 将参数、桶查找或通知查询错误映射到请求状态。
    if (op_ret) {
      set_req_state_err(s, op_ret);
    }
    dump_errno(s);
    end_header(s, this, "application/xml");

    // 失败时不返回可能已填充的配置列表。
    if (op_ret < 0) {
      return;
    }
    // 按 S3 通知文档格式输出选中的规则。
    notifications.dump_xml(s->formatter);
    rgw_flush_formatter_and_reset(s, s->formatter);
  }
};

// 根据迁移状态读取桶配置，再按可选标识筛选。
void RGWPSListNotifsOp::execute(optional_yield y) {
  std::string notif_name;
  // 从子资源中取得可选通知标识。
  op_ret = get_params(notif_name);
  // 无效参数在访问桶前直接返回。
  if (op_ret < 0) {
    return;
  }

  std::unique_ptr<rgw::sal::Bucket> bucket;
  // 按请求中的桶租户和桶名重新加载桶及其属性。
  op_ret = driver->load_bucket(this, rgw_bucket(s->bucket_tenant, s->bucket_name),
                               &bucket, y);
  // 桶不存在或加载失败时保留后端错误。
  if (op_ret < 0) {
    ldpp_dout(this, 4) << "failed to get bucket '" <<
      (s->bucket_tenant.empty() ? s->bucket_name : s->bucket_tenant + ":" + s->bucket_name) << 
      "' info, ret = " << op_ret << dendl;
    return;
  }

  // get all topics on a bucket
  rgw_pubsub_bucket_topics bucket_topics;
  // 只有确认所有区域组支持新版且旧主题对象已消失才读桶属性。
  if (rgw::all_zonegroups_support(*s->penv.site, rgw::zone_features::notification_v2) &&
      driver->stat_topics_v1(s->bucket_tenant, y, this) == -ENOENT) {
    // 直接解码加载到桶句柄上的通知属性。
    op_ret = get_bucket_notifications(this, bucket.get(), bucket_topics);
  } else {
    // 旧格式或探测结果不明确时回退到旧通知对象。
    const RGWPubSub ps(driver, get_account_or_tenant(s->owner.id), *s->penv.site);
    const RGWPubSub::Bucket b(ps, bucket.get());
    // 从旧版桶关联中取得同一形式的规则集合。
    op_ret = b.get_topics(this, bucket_topics, y);
  }
  // 两种读取路径的错误均不按空列表处理。
  if (op_ret < 0) {
    ldpp_dout(this, 4) << "failed to get list of topics from bucket '"
                       << s->bucket_name << "', ret=" << op_ret << dendl;
    return;
  }
  // 指定标识时只查一条，不进入全量枚举。
  if (!notif_name.empty()) {
    // get info of a specific notification
    // 在内部主题集合中按外部标识查找。
    const auto unique_topic = find_unique_topic(bucket_topics, notif_name);
    // 命中后转换为单条 S3 配置并结束。
    if (unique_topic) {
      notifications.list.emplace_back(*unique_topic);
      return;
    }
    // 单项查询缺失会报错，与重复删除的成功语义不同。
    op_ret = -ENOENT;
    ldpp_dout(this, 4) << "failed to get notification info for '" << notif_name << "', ret=" << op_ret << dendl;
    return;
  }
  // loop through all topics of the bucket
  // 未指定标识时逐项转换桶绑定。
  for (const auto& topic : bucket_topics.topics) {
    // 没有 S3 通知标识的内部项不进入响应。
    if (topic.second.s3_id.empty()) {
        // not an s3 notification
        continue;
    }
    // 将事件和过滤条件随主题一起转换为外部配置。
    notifications.list.emplace_back(topic.second);
  }
}

// 查询只检查桶通知读取动作，不执行写入时的逐主题发布检查。
int RGWPSListNotifsOp::verify_permission(optional_yield y) {
  // 未通过桶权限检查时返回访问拒绝。
  if (!verify_bucket_permission(this, s, rgw::IAM::s3GetBucketNotification)) {
    return -EACCES;
  }

  return 0;
}

// 实例入口为 GET 分配可按标识筛选的查询操作。
RGWOp* RGWHandler_REST_PSNotifs_S3::op_get() {
  return new RGWPSListNotifsOp();
}

// 实例入口为 PUT 创建通知文档解析和写入操作。
RGWOp* RGWHandler_REST_PSNotifs_S3::op_put() {
  return new RGWPSCreateNotifOp();
}

// 实例入口为 DELETE 创建通知清理操作。
RGWOp* RGWHandler_REST_PSNotifs_S3::op_delete() {
  return new RGWPSDeleteNotifOp();
}

// 通用 S3 桶路由命中通知查询后通过静态工厂创建操作。
RGWOp* RGWHandler_REST_PSNotifs_S3::create_get_op() {
    return new RGWPSListNotifsOp();
}

// 通用桶写入路由在通知子资源分支复用配置操作。
RGWOp* RGWHandler_REST_PSNotifs_S3::create_put_op() {
  return new RGWPSCreateNotifOp();
}

// 通用桶删除路由把通知子资源交给专用删除操作。
RGWOp* RGWHandler_REST_PSNotifs_S3::create_delete_op() {
  return new RGWPSDeleteNotifOp();
}
