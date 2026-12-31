// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "rgw_auth.h"
#include "rgw_auth_filters.h"
#include "rgw_rest.h"
#include "rgw_sts.h"
#include "rgw_web_idp.h"
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wdeprecated-declarations"

#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdeprecated-declarations"
#include "jwt-cpp/jwt.h"
#pragma clang diagnostic pop
#pragma GCC diagnostic pop
#include "rgw_oidc_provider.h"


namespace rgw::auth::sts {

// 验证外部 Web 令牌并构造身份应用器，角色信任关系由操作层检查。
class WebTokenEngine : public rgw::auth::Engine {
  // 约定的标签声明键，提取普通策略条件时跳过此项。
  static constexpr std::string_view princTagsNamespace = "https://aws.amazon.com/tags";
  // 借用网关上下文读取密钥地址验证配置。
  CephContext* const cct;
  // 通过存储驱动加载提供方、目标角色及所属账户。
  rgw::sal::Driver* driver;

  // 认证结果携带身份应用器或拒绝原因。
  using result_t = rgw::auth::Engine::result_t;
  // 展开后的标签以字符串键和值组成一项。
  using Pair = std::pair<std::string, std::string>;
  // 一个声明名可对应多个值，例如令牌的多个受众。
  using token_t = std::unordered_multimap<string, string>;
  // 仅折叠键和值都相同的主体标签。
  using principal_tags_t = std::set<Pair>;

  // 由所属策略提供，从请求中提取 Web 令牌。
  const rgw::auth::TokenExtractor* const extractor;
  // 借用策略的工厂，把已验证声明封装为应用器。
  const rgw::auth::WebIdentityApplier::Factory* const apl_factory;

  // 非空令牌才适用此引擎。
  bool is_applicable(const std::string& token) const noexcept;

  // 判断单个受众或客户端标识是否在登记列表中。
  bool is_client_id_valid(std::vector<std::string>& client_ids, const std::string& client_id) const;

  // 比较一张证书的指纹与提供方登记的候选值。
  bool is_cert_valid(const std::vector<std::string>& thumbprints, const std::string& cert) const;

  // 优先使用角色范围内的提供方，通过输出标志报告全局回退。
  int load_provider(const DoutPrefixProvider *dpp, optional_yield y,
                    const std::string& role_arn, const std::string& iss,
                    RGWOIDCProviderInfo& info,
                    bool& is_global_oidc) const;

  // 取 ARN 的账户段，可能是账户编号或传统租户。
  std::string get_role_tenant(const std::string& role_arn) const;

  // 取角色资源路径末段作为存储查找名。
  std::string get_role_name(const string& role_arn) const;

  // 读取签发者发现文档中的密钥集合地址。
  std::string get_cert_url(const std::string& iss, const DoutPrefixProvider *dpp,optional_yield y) const;

  // 同时交回普通声明、主体标签和全局提供方标志，声明缺失表示失败。
  std::tuple<boost::optional<WebTokenEngine::token_t>, boost::optional<WebTokenEngine::principal_tags_t>, bool>
  get_from_jwt(const DoutPrefixProvider* dpp, const std::string& token, const req_state* const s, optional_yield y) const;

 // 仅供已筛选的 RS 系列算法使用裸公钥参数验签。
 bool validate_signature_using_n_e(const DoutPrefixProvider* dpp, const jwt::decoded_jwt& decoded, const std::string &algorithm, const std::string& n, const std::string& e) const;

  // 发现并尝试候选密钥，验证未通过时以异常结束。
  void validate_signature (const DoutPrefixProvider* dpp, const jwt::decoded_jwt& decoded, const std::string& algorithm, const std::string& iss, const std::vector<std::string>& thumbprints, optional_yield y) const;

  // 把令牌与请求中的目标角色和会话名绑定到认证结果。
  result_t authenticate(const DoutPrefixProvider* dpp,
                        const std::string& token,
                        const req_state* s, optional_yield y) const;

  // 按 JSON 类型递归展开声明，数组元素共享键名。
  template <typename T>
  void recurse_and_insert(const string& key, const jwt::claim& c, T& t) const;
  // 收集普通声明供角色信任策略的条件求值。
  WebTokenEngine::token_t get_token_claims(const jwt::decoded_jwt& decoded) const;

  // 连接成功时移交套接字，全部候选失败返回负值。
  int create_connection(const DoutPrefixProvider* dpp, const std::string& hostname, int port) const;
  // 同步获取对端 PEM 证书链，默认连接端口为四百四十三。
  std::string connect_to_host_get_cert_chain(const DoutPrefixProvider* dpp, const std::string& hostname, int port = 443) const;
  // 取最后一个完整证书块，标记缺失时抛出异常。
  std::string extract_last_certificate(const DoutPrefixProvider* dpp, const std::string& pem_chain) const;
  // 按配置判断是否对密钥端点的链尾证书做指纹检查。
  bool verify_oidc_thumbprint(const DoutPrefixProvider* dpp, const std::string& cert_url,
      const std::vector<std::string>& thumbprints) const;
  // 释放 TLS 会话及上下文，文件描述符另由调用方关闭。
  void shutdown_ssl(const DoutPrefixProvider* dpp, SSL* ssl, SSL_CTX* ctx) const;

public:
  // 注册表持有的策略提供引擎依赖，这里只保存借用指针。
  WebTokenEngine(CephContext* const cct,
                    rgw::sal::Driver* driver,
                    const rgw::auth::TokenExtractor* const extractor,
                    const rgw::auth::WebIdentityApplier::Factory* const apl_factory)
    : cct(cct),
      driver(driver),
      extractor(extractor),
      apl_factory(apl_factory) {
  }

  // 为认证策略提供可识别的引擎名称。
  const char* get_name() const noexcept override {
    return "rgw::auth::sts::WebTokenEngine";
  }

  // 通用认证入口先从请求提取令牌，再交给带令牌的重载。
  result_t authenticate(const DoutPrefixProvider* dpp, const req_state* const s, optional_yield y) const override {
    return authenticate(dpp, extractor->get_token(s), s, y);
  }
}; /* class WebTokenEngine */

// 默认 Web 身份策略同时提供令牌读取和身份应用器构造接口。
class DefaultStrategy : public rgw::auth::Strategy,
                        public rgw::auth::TokenExtractor,
                        public rgw::auth::WebIdentityApplier::Factory {
  // 创建身份及系统请求包装时共用同一个存储驱动。
  rgw::sal::Driver* driver;
  // 保留外部隐式租户上下文引用，本策略的取令牌路径不读取它。
  const ImplicitTenants& implicit_tenant_context;

  /* The engine. */
  // 引擎作为策略成员存活，注册后由策略调用。
  const WebTokenEngine web_token_engine;

  // 独占指针把身份对象从工厂转交给认证框架。
  using aplptr_t = rgw::auth::IdentityApplier::aplptr_t;

  /* The method implements TokenExtractor for Web Token in req_state. */
  // 从已解析的表单读取 WebIdentityToken，缺失时得到空串。
  std::string get_token(const req_state* const s) const override {
    return s->info.args.get("WebIdentityToken");
  }

  // 将角色、会话、令牌声明和标签封装为可写入请求状态的身份。
  aplptr_t create_apl_web_identity( CephContext* cct,
                                    const req_state* s,
                                    const std::string& role_id,
                                    const std::string& role_session,
                                    const std::string& role_tenant,
                                    const std::unordered_multimap<std::string, std::string>& token,
                                    boost::optional<std::multimap<std::string, std::string>> role_tags,
                                    boost::optional<std::set<std::pair<std::string, std::string>>> principal_tags,
                                    std::optional<RGWAccountInfo> account,
                                    bool is_global_oidc) const override {
    // 在 Web 身份外增加系统请求处理，并移交可选账户信息。
    auto apl = rgw::auth::add_sysreq(cct, driver, s,
      rgw::auth::WebIdentityApplier(cct, driver, role_id, role_session,
                                    role_tenant, token, role_tags,
                                    principal_tags, std::move(account),
                                    is_global_oidc));
    // 包装对象随认证结果移交，工厂不再持有它。
    return aplptr_t(new decltype(apl)(std::move(apl)));
  }

public:
  // 让成员引擎通过当前策略的两个接口读取令牌并创建身份。
  DefaultStrategy(CephContext* const cct,
                  const ImplicitTenants& implicit_tenant_context,
                  rgw::sal::Driver* driver)
    : driver(driver),
      implicit_tenant_context(implicit_tenant_context),
      web_token_engine(cct, driver,
                        static_cast<rgw::auth::TokenExtractor*>(this),
                        static_cast<rgw::auth::WebIdentityApplier::Factory*>(this)) {
    /* When the constructor's body is being executed, all member engines
     * should be initialized. Thus, we can safely add them. */
    using Control = rgw::auth::Strategy::Control;
    // 以充分条件注册，令牌引擎成功即可结束该策略的认证。
    add_engine(Control::SUFFICIENT, web_token_engine);
  }

  // 标识整套 Web 身份策略，区别于内部单个引擎。
  const char* get_name() const noexcept override {
    return "rgw::auth::sts::DefaultStrategy";
  }
};

} // namespace rgw::auth::sts

// 四个 STS 操作共用响应收尾，扮演角色的操作还共用服务成员。
class RGWREST_STS : public RGWRESTOp {
protected:
  // 在角色鉴权时绑定请求身份，供后续执行使用。
  STS::STSService sts;
public:
  // 创建操作时尚未绑定用户，服务初始化留到请求阶段。
  RGWREST_STS() = default;
  // 将操作错误映射到请求状态并结束 HTTP 响应头。
  void send_response() override;
};

// 使用外部身份换取目标角色的临时会话。
class RGWSTSAssumeRoleWithWebIdentity : public RGWREST_STS {
protected:
  // 请求的有效秒数，空串由服务层按默认值处理。
  std::string duration;
  // 表单显式提供的 ProviderId，与令牌签发者分开保存。
  std::string providerId;
  // 客户端为本次会话附加的策略文档。
  std::string policy;
  // 目标角色的完整 ARN，授权时还要核对路径。
  std::string roleArn;
  // 用于生成扮演后用户标识的会话名。
  std::string roleSessionName;
  // 身份应用器写回的外部主体。
  std::string sub;
  // 令牌受众，缺失时应用器可用客户端标识补入。
  std::string aud;
  // 来自认证阶段 provider_id 参数的签发者。
  std::string iss;
public:
  // 由动作表创建，身份和角色要到请求处理时才可用。
  RGWSTSAssumeRoleWithWebIdentity() = default;
  // 检查角色信任文档以及有标签时的额外权限。
  int verify_permission(optional_yield y) override;
  // 用已授权角色和外部声明签发会话并编码凭证。
  void execute(optional_yield y) override;
  // 汇合表单与身份应用器提供的字段并验证会话策略。
  int get_params();
  // 标识通过 Web 身份扮演角色的请求。
  const char* name() const override { return "assume_role_web_identity"; }
  // 区分 Web 令牌与普通签名请求的角色操作。
  RGWOpType get_type() override { return RGW_STS_ASSUME_ROLE_WEB_IDENTITY; }
};

// 已通过 S3 认证的调用者申请角色会话。
class RGWSTSAssumeRole : public RGWREST_STS {
protected:
  // 请求秒数由服务层结合角色最大时长校验。
  std::string duration;
  // 调用者传入的外部标识，随角色请求交给服务层。
  std::string externalId;
  // 本次会话附加的权限策略原文。
  std::string policy;
  // 被扮演角色的完整资源标识。
  std::string roleArn;
  // 与角色标识一起生成会话用户的名称。
  std::string roleSessionName;
  // 表单携带的多因素认证设备序列号。
  std::string serialNumber;
  // 与设备序列号一同传递的验证码字符串。
  std::string tokenCode;
public:
  // 由普通扮演动作工厂构造，稍后绑定请求上下文。
  RGWSTSAssumeRole() = default;
  // 以普通扮演动作评估目标角色的信任策略。
  int verify_permission(optional_yield y) override;
  // 调用服务重新读取角色并生成临时凭证。
  void execute(optional_yield y) override;
  // 收集角色会话参数并检查附加文档。
  int get_params();
  // 标识普通角色会话请求。
  const char* name() const override { return "assume_role"; }
  // 向框架报告普通扮演动作类型。
  RGWOpType get_type() override { return RGW_STS_ASSUME_ROLE; }
};

// 为调用用户生成临时凭证，保留其身份信息。
class RGWSTSGetSessionToken : public RGWREST_STS {
protected:
  // 请求的凭证寿命，显式值按秒检查范围。
  std::string duration;
  // 随会话请求传递的设备标识。
  std::string serialNumber;
  // 接收验证码原文，参数读取阶段不校验其真伪。
  std::string tokenCode;
public:
  // 工厂创建空操作，执行时才构造请求专用服务。
  RGWSTSGetSessionToken() = default;
  // 为当前认证身份生成并输出会话凭证。
  void execute(optional_yield y) override;
  // 在调用用户的租户范围检查取令牌权限。
  int verify_permission(optional_yield y) override;
  // 检查时长的十进制格式及上下限。
  int get_params();
  // 标识用户会话令牌申请。
  const char* name() const override { return "get_session_token"; }
  // 区别于通过角色切换签发凭证的操作。
  RGWOpType get_type() override { return RGW_STS_GET_SESSION_TOKEN; }
};

// 从当前认证上下文回答调用者身份查询。
class RGWSTSGetCallerIdentity : public RGWREST_STS {
public:
  // 由身份查询动作工厂创建，无需保存表单副本。
  RGWSTSGetCallerIdentity() = default;
  // 汇合调用者 ARN、策略环境中的用户标识及账户字段。
  void execute(optional_yield y) override;
  // 请求仍需认证，但本操作不再要求额外策略许可。
  int verify_permission(optional_yield y) override;
  // 标识查询自身身份的请求。
  const char* name() const override { return "get_caller_identity"; }
  // 向框架报告身份查询操作类型。
  RGWOpType get_type() override { return RGW_STS_GET_CALLER_IDENTITY; }
};

// 为 Web 身份请求接入注册表中的 STS 认证策略。
class RGW_Auth_STS {
public:
  // 将认证结果应用到请求状态，失败时返回拒绝原因。
  static int authorize(const DoutPrefixProvider *dpp,
                       rgw::sal::Driver* driver,
                       const rgw::auth::StrategyRegistry& auth_registry,
                       req_state *s, optional_yield y);
};

// 负责 STS 表单动作分派及请求认证策略选择。
class RGWHandler_REST_STS : public RGWHandler_REST {
  // 借用注册表，按动作选择 Web 令牌或 S3 认证。
  const rgw::auth::StrategyRegistry& auth_registry;
  // 从动作表创建请求操作，缺失或未知动作返回空指针。
  RGWOp *op_post() override;
public:

  // 供 S3 无桶 POST 路由在创建处理器前识别动作。
  static bool action_exists(const req_state* s);

  // 处理器保留认证注册表引用，请求和连接由初始化阶段绑定。
  RGWHandler_REST_STS(const rgw::auth::StrategyRegistry& auth_registry)
    : RGWHandler_REST(),
      auth_registry(auth_registry) {}
  // 处理器析构不负责销毁借用的注册表。
  ~RGWHandler_REST_STS() override = default;

  // 标记 STS 协议并初始化通用请求处理器。
  int init(rgw::sal::Driver* driver,
           req_state *s,
           rgw::io::BasicClient *cio) override;
  // 只有 Web 身份扮演动作进入专用令牌认证。
  int authorize(const DoutPrefixProvider* dpp, optional_yield y) override;
  // 认证之后没有额外的处理器初始化步骤，操作仍须检查权限。
  int postauth_init(optional_yield y) override { return 0; }
};

// 提供直接获取 STS 请求处理器的管理器接口。
class RGWRESTMgr_STS : public RGWRESTMgr {
public:
  // 管理器自身不保存请求级身份信息。
  RGWRESTMgr_STS() = default;
  // 无额外持有的请求资源需要释放。
  ~RGWRESTMgr_STS() override = default;

  // 当前管理器直接接管资源，不按 URI 再向下选择子管理器。
  RGWRESTMgr *get_resource_mgr(req_state* const s,
                               const std::string& uri,
                               std::string* const out_uri) override {
    return this;
  }

  // 用传入的认证注册表创建独立请求处理器。
  RGWHandler_REST* get_handler(rgw::sal::Driver* driver,
			       req_state*,
                               const rgw::auth::StrategyRegistry&,
                               const std::string&) override;
};
