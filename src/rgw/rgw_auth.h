// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <functional>
#include <optional>
#include <ostream>
#include <type_traits>
#include <system_error>
#include <utility>

#include <fmt/ostream.h>

#include "include/expected.hpp"
#include "include/function2.hpp"

#include "rgw_common.h"
#include "rgw_web_idp.h"
#include "rgw_keystone_scope.h"

// 匿名请求使用固定用户标识，供所有权接口识别。
#define RGW_USER_ANON_ID "anonymous"

class RGWCtl;
struct rgw_log_entry;
struct req_state;

namespace rgw {
namespace auth {

// 认证接口可用系统错误携带失败原因。
using Exception = std::system_error;


/* Load information about identity that will be used by RGWOp to authorize
 * any operation that comes from an authenticated user. */
// 操作鉴权通过统一身份接口查询所有者、权限和策略主体。
class Identity {
public:
  // 以授权对象的字符串标识为键，值为该项授予的权限位。
  typedef std::map<std::string, int> aclspec_t;

  virtual ~Identity() = default;

  /* Return the ACLOwner for resources created by this identity. */
  // 返回新建资源应记录的所有者，可能是用户所属的账号。
  virtual ACLOwner get_aclowner() const = 0;

  /* Translate the ACL provided in @aclspec into concrete permission set that
   * can be used during the authorization phase (RGWOp::verify_permission).
   * On error throws rgw::auth::Exception storing the reason.
   *
   * NOTE: an implementation is responsible for giving the real semantic to
   * the items in @aclspec. That is, their meaning may depend on particular
   * applier that is being used. */
  // 按当前身份能识别的键合并访问控制列表中的授权。
  virtual uint32_t get_perms_from_aclspec(const DoutPrefixProvider* dpp, const aclspec_t& aclspec) const = 0;

  /* Verify whether a given identity *can be treated as* an admin.
   * On error throws rgw::auth::Exception storing the reason. */
  // 判断身份能否使用管理员权限。
  virtual bool is_admin() const = 0;

  /* Verify whether a given identity is the rgw_owner specified in @o.
   * On internal error throws rgw::auth::Exception storing the reason. */
  // 按所有者的实际类型核对用户或账号归属。
  virtual bool is_owner_of(const rgw_owner& o) const = 0;

  /* Verify whether a given identity is the root user. */
  // 根身份的判定取决于具体认证后端。
  virtual bool is_root() const = 0;

  /* Verify whether a given identity is the root user and the owner of the
   * rgw_owner specified in @o. */
  // 只有根身份同时拥有目标资源才满足此条件。
  virtual bool is_root_of(const rgw_owner& o) const {
    return is_root() && is_owner_of(o);
  }

  /* Return the permission mask that is used to narrow down the set of
   * operations allowed for a given identity. This method reflects the idea
   * of subuser tied to RGWUserInfo. On  error throws rgw::auth::Exception
   * with the reason. */
  // 提供本次凭证的权限掩码，供请求进一步限制访问。
  virtual uint32_t get_perm_mask() const = 0;

  // 通过固定匿名用户的归属关系识别匿名请求。
  virtual bool is_anonymous() const {
    /* If the identity owns the anonymous account (rgw_user), it's considered
     * the anonymous identity. On error throws rgw::auth::Exception storing
     * the reason. */
    return is_owner_of(rgw_user(RGW_USER_ANON_ID));
  }

  virtual void to_str(std::ostream& out) const = 0;

  /* Verify whether a given identity corresponds to an identity in the
     provided set */
  // 检查当前身份能否匹配策略中的指定主体。
  virtual bool is_identity(const Principal& p) const = 0;

  /* Identity Type: RGW/ LDAP/ Keystone */
  // 让策略求值区分角色、联合身份和普通用户等类型。
  virtual uint32_t get_identity_type() const = 0;

  /* Identity ARN */
  // 能表示为调用者资源名时才返回有效值。
  virtual std::optional<rgw::ARN> get_caller_identity() const = 0;

  /* Name of Account */
  // 返回后端提供的账号名，部分身份只返回空串。
  virtual std::string get_acct_name() const = 0;

  /* Subuser of Account */
  // 给出本次使用的子用户，空串表示未提供。
  virtual std::string get_subuser() const = 0;

  /* Identity's tenant namespace */
  // 返回当前身份使用的租户命名空间。
  virtual const std::string& get_tenant() const = 0;

  /* Return the identity's account info if present */
  // 借用身份持有的账号记录，未加入账号时可为空。
  virtual const std::optional<RGWAccountInfo>& get_account() const = 0;

  /* write any auth-specific fields that are safe to expose in the ops log */
  virtual void write_ops_log_entry(rgw_log_entry& entry) const {};
};

inline std::ostream& operator<<(std::ostream& out,
                                const rgw::auth::Identity& id) {
  id.to_str(out);
  return out;
}


// Return an identity for the given user after loading its account and policies.
// 为只有用户资料的旧认证路径补建身份，可另取策略副本。
auto transform_old_authinfo(const DoutPrefixProvider* dpp,
                            optional_yield y,
                            sal::Driver* driver,
                            sal::User* user,
                            std::vector<IAM::Policy>* policies_ = nullptr)
  -> tl::expected<std::unique_ptr<Identity>, int>;

// Load the user account and all user/group policies. May throw
// PolicyParseException on malformed policy.
// 加载所属账号并追加用户和组策略，失败时输出可能已部分填充。
int load_account_and_policies(const DoutPrefixProvider* dpp,
                              optional_yield y,
                              sal::Driver* driver,
                              const RGWUserInfo& info,
                              const sal::Attrs& attrs,
                              std::optional<RGWAccountInfo>& account,
                              std::vector<IAM::Policy>& policies);


/* Interface for classes applying changes to request state/RADOS store
 * imposed by a particular rgw::auth::Engine.
 *
 * In contrast to rgw::auth::Engine, implementations of this interface
 * are allowed to handle req_state or RGWUserCtl in the read-write manner.
 *
 * It's expected that most (if not all) of implementations will also
 * conform to rgw::auth::Identity interface to provide authorization
 * policy (ACLs, account's ownership and entitlement). */
// 引擎选定身份后，由此对象把用户和策略写入请求。
class IdentityApplier : public Identity {
public:
  // 身份应用对象从认证结果独占转交给请求。
  typedef std::unique_ptr<IdentityApplier> aplptr_t;

  virtual ~IdentityApplier() {};

  /* Fill provided RGWUserInfo with information about the account that
   * RGWOp will operate on. Errors are handled solely through exceptions.
   *
   * XXX: be aware that the "account" term refers to rgw_user. The naming
   * is legacy. */
  // 返回操作使用的用户句柄，具体实现可能在此创建本地用户。
  virtual auto load_acct_info(const DoutPrefixProvider* dpp) const -> std::unique_ptr<rgw::sal::User> = 0; /* out */

  /* Apply any changes to request state. This method will be most useful for
   * TempURL of Swift API. */
  // 在用户与权限掩码就绪后补充策略、条件或协议参数。
  virtual void modify_request_state(const DoutPrefixProvider* dpp, req_state* s) const {}      /* in/out */
};


/* Interface class for completing the two-step authentication process.
 * Completer provides the second step - the complete() method that should
 * be called after Engine::authenticate() but before *committing* results
 * of an RGWOp (or sending a response in the case of non-mutating ops).
 *
 * The motivation driving the interface is to address those authentication
 * schemas that require message integrity verification *without* in-memory
 * data buffering. Typical examples are AWS Auth v4 and the auth mechanism
 * of browser uploads facilities both in S3 and Swift APIs (see RGWPostObj).
 * The workflow of request from the authentication point-of-view does look
 * like following one:
 *  A. authenticate (Engine::authenticate),
 *  B. authorize (see RGWOp::verify_permissions),
 *  C. execute-prepare (init potential data modifications),
 *  D. authenticate-complete - (Completer::complete),
 *  E. execute-commit - commit the modifications from point C. */
// 需要读取请求体才能完成的认证由操作在提交前收尾。
class Completer {
public:
  /* It's expected that Completers would tend to implement many interfaces
   * and be used not only in req_state::auth::completer. Ref counting their
   * instances would be helpful. */
  // 请求和输入过滤器可共享同一个校验对象。
  typedef std::shared_ptr<Completer> cmplptr_t;

  virtual ~Completer() = default;

  /* Complete the authentication process. Return boolean indicating whether
   * the completion succeeded. On error throws rgw::auth::Exception storing
   * the reason. */
  // 返回假表示最终校验失败，调用方应停止提交。
  virtual bool complete() = 0;

  /* Apply any changes to request state. The initial use case was injecting
   * the AWSv4 filter over rgw::io::RestfulClient in req_state. */
  // 在读取请求体前安装校验所需的过滤器或状态。
  virtual void modify_request_state(const DoutPrefixProvider* dpp, req_state* s) = 0;     /* in/out */
};


/* Interface class for authentication backends (auth engines) in RadosGW.
 *
 * An engine is supposed only to authenticate (not authorize!) requests
 * basing on their req_state and - if access has been granted - provide
 * an upper layer with:
 *  - rgw::auth::IdentityApplier to commit all changes to the request state as
 *    well as to the RADOS store (creating an account, synchronizing
 *    user-related information with external databases and so on).
 *  - rgw::auth::Completer (optionally) to finish the authentication
 *    of the request. Typical use case is verifying message integrity
 *    in AWS Auth v4 and browser uploads (RGWPostObj).
 *
 * Both of them are supposed to be wrapped in Engine::AuthResult.
 *
 * The authentication process consists of two steps:
 *  - Engine::authenticate() which should be called before *initiating*
 *    any modifications to RADOS store that are related to an operation
 *    a client wants to perform (RGWOp::execute).
 *  - Completer::complete() supposed to be called, if completer has been
 *    returned, after the authenticate() step but before *committing*
 *    those modifications or sending a response (RGWOp::complete).
 *
 * An engine outlives both Applier and Completer. It's intended to live
 * since RadosGW's initialization and handle multiple requests till
 * a reconfiguration.
 *
 * Auth engine MUST NOT make any changes to req_state nor RADOS store.
 * This is solely an Applier's responsibility!
 *
 * Separation between authentication and global state modification has
 * been introduced because many auth engines are orthogonal to appliers
 * and thus they can be decoupled. Additional motivation is to clearly
 * distinguish all portions of code modifying data structures. */
// 引擎以只读请求为输入，返回认证决定及后续应用对象。
class Engine {
public:
  virtual ~Engine() = default;

  // 结果同时携带策略控制所需的状态和成功后才能取用的对象。
  class AuthResult {
    // 用专用标记区分明确拒绝和普通未通过的构造路径。
    struct rejection_mark_t {};
    // 此标志优先于应用对象是否存在，决定是否强制停止尝试。
    bool is_rejected = false;
    // 失败原因供策略选择并返回给协议层，成功时初值为零。
    int reason = 0;

    // 前项持有身份，后项可选，用于延后完成请求体校验。
    std::pair<IdentityApplier::aplptr_t, Completer::cmplptr_t> result_pair;

    // 只有错误码时构造普通未通过结果。
    explicit AuthResult(const int reason)
      : reason(reason) {
    }

    // 带拒绝标记的结果会终止当前策略遍历。
    AuthResult(rejection_mark_t&&, const int reason)
      : is_rejected(true),
        reason(reason) {
    }

    /* Allow only the reasonable combinations - returning just Completer
     * without accompanying IdentityApplier is strictly prohibited! */
    // 无需第二阶段校验时只保存身份。
    explicit AuthResult(IdentityApplier::aplptr_t&& applier)
      : result_pair(std::move(applier), nullptr) {
    }

    // 同时接管身份和后续校验对象的引用。
    AuthResult(IdentityApplier::aplptr_t&& applier,
               Completer::cmplptr_t&& completer)
      : result_pair(std::move(applier), std::move(completer)) {
    }

  public:
    // 引擎结果与栈中控制标志共同决定下一步。
    enum class Status {
      /* Engine doesn't grant the access but also doesn't reject it. */
      // 普通未通过仍可能允许其他引擎尝试。
      DENIED,

      /* Engine successfully authenticated requester. */
      // 凭证已通过当前引擎，操作权限仍待检查。
      GRANTED,

      /* Engine strictly indicates that a request should be rejected
       * without trying any further engine. */
      // 明确拒绝会停止本层遍历，回退项仍保留先前结果。
      REJECTED
    };

    // 必须在移走身份前读取状态，移走后首项会变空。
    Status get_status() const {
      // 显式拒绝优先，不与普通的无身份结果混淆。
      if (is_rejected) {
        return Status::REJECTED;
      // 没有应用对象时不能判为认证成功。
      } else if (! result_pair.first) {
        return Status::DENIED;
      } else {
        return Status::GRANTED;
      }
    }

    // 取回失败原因而不消费认证对象。
    int get_reason() const {
      return reason;
    }

    // 取走唯一的应用对象，后续由请求持有。
    IdentityApplier::aplptr_t get_applier() {
      return std::move(result_pair.first);
    }

    // 允许调用者移走结果持有的校验对象引用。
    Completer::cmplptr_t&& get_completer() {
      return std::move(result_pair.second);
    }

    // 构造要求停止尝试的拒绝结果。
    static AuthResult reject(const int reason = -EACCES) {
      return AuthResult(rejection_mark_t(), reason);
    }

    // 由引擎对应的控制标志决定普通失败能否继续。
    static AuthResult deny(const int reason = -EACCES) {
      return AuthResult(reason);
    }

    // 仅提交身份，表示没有附加的完成步骤。
    static AuthResult grant(IdentityApplier::aplptr_t&& applier) {
      return AuthResult(std::move(applier));
    }

    // 将初步认证结果和仍待执行的校验一同交给策略。
    static AuthResult grant(IdentityApplier::aplptr_t&& applier,
                            Completer::cmplptr_t&& completer) {
      return AuthResult(std::move(applier), std::move(completer));
    }
  };

  // 各引擎与嵌套策略使用同一结果类型。
  using result_t = AuthResult;

  /* Get name of the auth engine. */
  // 返回策略遍历时用于标识引擎的名称。
  virtual const char* get_name() const noexcept = 0;

  /* Throwing method for identity verification. When the check is positive
   * an implementation should return Engine::result_t containing:
   *  - a non-null pointer to an object conforming the Applier interface.
   *    Otherwise, the authentication is treated as failed.
   *  - a (potentially null) pointer to an object conforming the Completer
   *    interface.
   *
   * On error throws rgw::auth::Exception containing the reason. */
  // 认证时可沿用请求的让出上下文，选定结果后再修改请求。
  virtual result_t authenticate(const DoutPrefixProvider* dpp, const req_state* s, optional_yield y) const = 0;
};


/* Interface for extracting a token basing from data carried by req_state. */
// 将协议特有的令牌提取方式与验证逻辑分离。
class TokenExtractor {
public:
  virtual ~TokenExtractor() = default;
  // 从只读请求中取得供引擎验证的令牌。
  virtual std::string get_token(const req_state* s) const = 0;
};


/* Abstract class for stacking sub-engines to expose them as a single
 * Engine. It is responsible for ordering its sub-engines and managing
 * fall-backs between them. Derivative is supposed to encapsulate engine
 * instances and add them using the add_engine() method in the order it
 * wants to be tried during the call to authenticate().
 *
 * Each new Strategy should be exposed to StrategyRegistry for handling
 * the dynamic reconfiguration. */
// 策略本身也是引擎，可将一组认证方式嵌入另一组。
class Strategy : public Engine {
public:
  /* Specifiers controlling what happens when an associated engine fails.
   * The names and semantic has been borrowed mostly from libpam. */
  // 控制标志随引擎登记，分别决定是否继续和保留哪次结果。
  enum class Control {
    /* Failure of an engine injected with the REQUISITE specifier aborts
     * the strategy's authentication process immediately. No other engine
     * will be tried. */
    // 必须通过此项，通过后仍继续后续检查。
    REQUISITE,

    /* Success of an engine injected with the SUFFICIENT specifier ends
     * strategy's authentication process successfully. However, denying
     * doesn't abort it -- there will be fall-back to following engine
     * if the one that failed wasn't the last one. */
    // 成功立即采用，普通失败则保存本次原因并继续。
    SUFFICIENT,

    /* Like SUFFICIENT with the exception that on failure the reason code
     * is not overridden. Instead, it's taken directly from the last tried
     * non-FALLBACK engine. If there was no previous non-FALLBACK engine
     * in a Strategy, then the result_t::deny(reason = -EACCES) is used. */
    // 成功立即采用，失败保留此前结果，明确拒绝仍会停止。
    FALLBACK,
  };

  // 按登记顺序选择结果，此步尚未把用户安装到请求。
  Engine::result_t authenticate(const DoutPrefixProvider* dpp, const req_state* s, optional_yield y) const override final;

  // 空栈没有可尝试的引擎，认证会保留初始拒绝结果。
  bool is_empty() const {
    return auth_stack.empty();
  }

  // 将选中的身份应用到请求，零表示可以进入后续处理。
  static int apply(const DoutPrefixProvider* dpp, const Strategy& auth_strategy, req_state* s, optional_yield y) noexcept;

private:
  /* Using the reference wrapper here to explicitly point out we are not
   * interested in storing nulls while preserving the dynamic polymorphism. */
  // 每项借用引擎并保存该引擎在本策略中的控制方式。
  using stack_item_t = std::pair<std::reference_wrapper<const Engine>,
                                 Control>;
  // 遍历顺序与追加顺序一致。
  std::vector<stack_item_t> auth_stack;

protected:
  // 只保存引用，引擎必须在策略使用期间保持有效。
  void add_engine(Control ctrl_flag, const Engine& engine) noexcept;
};


/* A class aggregating the knowledge about all Strategies in RadosGW. It is
 * responsible for handling the dynamic reconfiguration on e.g. realm update.
 * The definition is in rgw/rgw_auth_registry.h,
 *
 * Each new Strategy should be exposed to it. */
// 协议入口通过注册表选择对应认证策略。
class StrategyRegistry;

// 将联合身份令牌映射到角色所在的账号或本地用户。
class WebIdentityApplier : public IdentityApplier {
  // 令牌主体作为联合用户标识。
  std::string sub;
  // 签发者原值用于请求参数，去掉协议后用于条件键。
  std::string iss;
  // 受众声明缺失时请求参数可回退到客户端标识。
  std::string aud;
  // 客户端标识优先取同名声明，缺失时尝试授权方。
  std::string client_id;
  // 联合用户的显示名，允许声明中未提供。
  std::string user_name;
protected:
  // 创建本地用户时读取桶限制和默认配额。
  CephContext* const cct;
  // 借用存储驱动查找联合用户及其已有桶。
  rgw::sal::Driver* driver;
  // 记录本次联合登录关联的角色标识。
  std::string role_id;
  // 保存创建身份时传入的角色会话名。
  std::string role_session;
  // 联合用户键使用角色的租户。
  std::string role_tenant;
  // 保留同名的多个声明，逐项加入策略条件。
  std::unordered_multimap<std::string, std::string> token_claims;
  // 角色标签还会以资源标签形式参与策略匹配。
  boost::optional<std::multimap<std::string,std::string>> role_tags;
  // 令牌携带的主体标签按键值对去重。
  boost::optional<std::set<std::pair<std::string, std::string>>> principal_tags;
  // 已有所属账号时不必为联合用户写入本地记录。
  std::optional<RGWAccountInfo> account;
  // 全局提供者使用专用的主体账号段。
  bool is_global_oidc;

  // 生成去掉协议前缀的提供者地址。
  std::string get_idp_url() const;

  // 必要时按选定命名空间排他创建联合用户。
  void create_account(const DoutPrefixProvider* dpp,
                      const rgw_user& acct_user,
                      const std::string& display_name,
                      RGWUserInfo& user_info) const;     /* out */
public:
  // 保留原始声明集合，同时提取身份映射所需的单值字段。
  WebIdentityApplier( CephContext* const cct,
                      rgw::sal::Driver* driver,
                      const std::string& role_id,
                      const std::string& role_session,
                      const std::string& role_tenant,
                      const std::unordered_multimap<std::string, std::string>& token_claims,
                      boost::optional<std::multimap<std::string,std::string>> role_tags,
                      boost::optional<std::set<std::pair<std::string, std::string>>> principal_tags,
                      std::optional<RGWAccountInfo> account,
                      bool is_global_oidc = false)
      : cct(cct),
      driver(driver),
      role_id(role_id),
      role_session(role_session),
      role_tenant(role_tenant),
      token_claims(token_claims),
      role_tags(role_tags),
      principal_tags(principal_tags),
      account(std::move(account)),
      is_global_oidc(is_global_oidc)
  {
      // 只有存在主体声明才填入用户标识。
      const auto& sub = token_claims.find("sub");
      if(sub != token_claims.end()) {
        this->sub = sub->second;
      }

      // 保存签发者原文，匹配提供者时再规范化。
      const auto& iss = token_claims.find("iss");
      if(iss != token_claims.end()) {
        this->iss = iss->second;
      }

      // 单值受众用于请求参数，完整集合仍留在声明表中。
      const auto& aud = token_claims.find("aud");
      if(aud != token_claims.end()) {
        this->aud = aud->second;
      }

      // 显式客户端标识优先，即使其值为空也不会改查授权方。
      const auto& client_id = token_claims.find("client_id");
      if(client_id != token_claims.end()) {
        this->client_id = client_id->second;
      } else {
        // 只有前一项不存在才尝试 azp 声明。
        const auto& azp = token_claims.find("azp");
        if (azp != token_claims.end()) {
          this->client_id = azp->second;
        }
      }

      // 优先采用令牌中的用户名。
      const auto& user_name = token_claims.find("username");
      if(user_name != token_claims.end()) {
        this->user_name = user_name->second;
      } else {
        // 缺少用户名时兼容另一种声明名。
        const auto& given_username = token_claims.find("given_username");
        if (given_username != token_claims.end()) {
          this->user_name = given_username->second;
        }
      }
  }

  // 将联合身份参数、声明和标签加入请求。
  void modify_request_state(const DoutPrefixProvider *dpp, req_state* s) const override;

  // 优先返回账号所有者，否则使用联合用户键。
  ACLOwner get_aclowner() const override;

  // 此类身份不从访问控制列表提取权限。
  uint32_t get_perms_from_aclspec(const DoutPrefixProvider* dpp, const aclspec_t& aclspec) const  override {
    return RGW_PERM_NONE;
  }

  // 联合登录本身不赋予管理员身份。
  bool is_admin() const override {
    return false;
  }

  // 按账号是否存在选择唯一的所有者类型。
  bool is_owner_of(const rgw_owner& o) const override;

  // 联合身份不作为根用户。
  bool is_root() const override {
    return false;
  }

  // 联合身份的传统权限掩码为空。
  uint32_t get_perm_mask() const override {
    return RGW_PERM_NONE;
  }

  void to_str(std::ostream& out) const override;

  // 按提供者地址和作用域匹配联合主体。
  bool is_identity(const Principal& p) const override;

  // 返回临时用户或映射到可持久化的联合用户。
  auto load_acct_info(const DoutPrefixProvider* dpp) const -> std::unique_ptr<rgw::sal::User> override;

  // 策略求值时标为网络联合身份。
  uint32_t get_identity_type() const override {
    return TYPE_WEB;
  }

  // 此实现不提供调用者资源名。
  std::optional<rgw::ARN> get_caller_identity() const override {
    return std::nullopt;
  }

  // 从令牌提取的用户名充当显示名称。
  std::string get_acct_name() const override {
    return this->user_name;
  }

  // 联合登录不绑定本地子用户。
  std::string get_subuser() const override {
    return {};
  }
  // 将角色所属租户作为当前身份租户。
  const std::string& get_tenant() const override {
    return role_tenant;
  }
  // 返回随角色传入的可选账号。
  const std::optional<RGWAccountInfo>& get_account() const override {
    return account;
  }
  void write_ops_log_entry(rgw_log_entry& entry) const override;

  // 由协议实现提供联合身份的具体构造方式。
  struct Factory {
    virtual ~Factory() {}

    // 将角色、令牌、两类标签及提供者范围交给工厂。
    virtual aplptr_t create_apl_web_identity( CephContext* cct,
                                              const req_state* s,
                                              const std::string& role_id,
                                              const std::string& role_session,
                                              const std::string& role_tenant,
                                              const std::unordered_multimap<std::string, std::string>& token,
                                              boost::optional<std::multimap<std::string, std::string>>,
                                              boost::optional<std::set<std::pair<std::string, std::string>>> principal_tags,
                                              std::optional<RGWAccountInfo> account,
                                              bool is_global_oidc) const = 0;
  };
};

// 观察隐式租户配置，供远端身份选择本地用户键。
class ImplicitTenants: public md_config_obs_t {
public:
  // 两个协议各占一位，负一表示配置无法识别。
  enum implicit_tenant_flag_bits {IMPLICIT_TENANTS_SWIFT=1,
	IMPLICIT_TENANTS_S3=2, IMPLICIT_TENANTS_BAD = -1, };
private:
  // 缓存最近一次解析出的协议位组合。
  int saved;
  // 在初始化和配置更新时重新解析开关。
  void recompute_value(const ConfigProxy& );
  // 一次用户查找用同一份取值判断协议开关和分离模式。
  class ImplicitTenantValue {
    friend class ImplicitTenants;
    // 保存取值时复制的位组合，后续判断不再读取配置。
    int v;
    // 仅由外层观察者从缓存构造快照。
    ImplicitTenantValue(int v) : v(v) {};
  public:
    // 恰好一个协议启用时必须隔离两种用户键。
    bool inline is_split_mode()
    {
      assert(v != IMPLICIT_TENANTS_BAD);
      return v == IMPLICIT_TENANTS_SWIFT || v == IMPLICIT_TENANTS_S3;
    }
    // 检查当前协议对应的位，调用前要求配置有效。
    bool inline implicit_tenants_for_(const implicit_tenant_flag_bits bit)
    {
      assert(v != IMPLICIT_TENANTS_BAD);
      return static_cast<bool>(v&bit);
    }
  };
public:
  // 构造时即读取配置，无需等待变更通知。
  ImplicitTenants(const ConfigProxy& c) { recompute_value(c);}
  // 返回值副本供同一轮映射复用。
  ImplicitTenantValue get_value() const {
    return ImplicitTenantValue(saved);
  }
private:
  // 只订阅影响远端租户映射的配置项。
  std::vector<std::string> get_tracked_keys() const noexcept override;
  // 相关配置发生变化时刷新缓存。
  void handle_conf_change(const ConfigProxy& conf,
    const std::set <std::string> &changed) override;
};

// 声明面向 Swift 的隐式租户查询接口。
std::tuple<bool,bool> implicit_tenants_enabled_for_swift(CephContext * const cct);
// 声明面向 S3 的隐式租户查询接口。
std::tuple<bool,bool> implicit_tenants_enabled_for_s3(CephContext * const cct);

/* rgw::auth::RemoteApplier targets those authentication engines which don't
 * need to ask the RADOS store while performing the auth process. Instead,
 * they obtain credentials from an external source like Keystone or LDAP.
 *
 * As the authenticated user may not have an account yet, RGWRemoteAuthApplier
 * must be able to create it basing on data passed by an auth engine. Those
 * data will be used to fill RGWUserInfo structure. */
// 将外部认证结果映射为本地用户并补充远端策略条件。
class RemoteApplier : public IdentityApplier {
public:
  // 保存认证后端提供的原始身份，供映射和权限判断复用。
  class AuthInfo {
    friend class RemoteApplier;
  protected:
    // 原始用户键可能尚未补入隐式租户。
    const rgw_user acct_user;
    // 映射到本地用户时采用的显示名。
    const std::string acct_name;
    // 外部凭证给出的权限掩码。
    const uint32_t perm_mask;
    // 根据后端传入的权限级别确定管理员资格。
    const bool is_admin;
    // 非零类型可写入首次创建的本地用户。
    const uint32_t acct_type;
    // 本次认证使用的访问密钥标识。
    const std::string access_key_id;
    // 保存后端传入的子用户信息供操作记录使用。
    const std::string subuser;
    // 外部服务返回的 Keystone 用户名。
    const std::string keystone_user;
    // 令牌可选的 Keystone 授权范围。
    const std::optional<rgw::keystone::ScopeInfo> keystone_scope;
    // 角色名在写入条件环境时转成小写。
    const std::vector<std::string> keystone_roles;
    // 独立于本地映射键的 Keystone 用户标识。
    const std::string keystone_user_id;

  public:
    // 用明确的级别区分管理员和普通远端用户。
    enum class acct_privilege_t {
      IS_ADMIN_ACCT,
      IS_PLAIN_ACCT
    };

    // 未绑定子用户时传入的空值。
    static const std::string NO_SUBUSER;
    // 没有访问密钥标识时使用的空值。
    static const std::string NO_ACCESS_KEY;
    // 非 Keystone 身份可省去外部用户名。
    static const std::string NO_KEYSTONE_USER;

    // 将后端身份和权限级别固定为本轮认证的输入。
    AuthInfo(const rgw_user& acct_user,
             const std::string& acct_name,
             const uint32_t perm_mask,
             const acct_privilege_t level,
             const std::string access_key_id,
             const std::string subuser,
             const std::string keystone_user,
             const uint32_t acct_type=TYPE_NONE,
             std::optional<rgw::keystone::ScopeInfo> keystone_scope=std::nullopt,
             std::vector<std::string> keystone_roles = {},
             const std::string keystone_user_id = {}
            )
    : acct_user(acct_user),
      acct_name(acct_name),
      perm_mask(perm_mask),
      is_admin(acct_privilege_t::IS_ADMIN_ACCT == level),
      acct_type(acct_type),
      access_key_id(access_key_id),
      subuser(subuser),
      keystone_user(keystone_user),
      keystone_scope(std::move(keystone_scope)),
      keystone_roles(std::move(keystone_roles)),
      keystone_user_id(keystone_user_id) {
    }
  };

  // 沿用统一身份接口的授权项映射。
  using aclspec_t = rgw::auth::Identity::aclspec_t;
  // 额外的后端匹配规则返回可并入默认结果的权限位。
  typedef std::function<uint32_t(const aclspec_t&)> acl_strategy_t;

protected:
  // 提供新建用户所需的本地配置。
  CephContext* const cct;

  /* Read-write is intensional here due to RGWUserInfo creation process. */
  // 允许远端身份首次访问时写入本地用户。
  rgw::sal::Driver* driver;

  /* Supplemental strategy for extracting permissions from ACLs. Its results
   * will be combined (ORed) with a default strategy that is responsible for
   * handling backward compatibility. */
  // 可选回调负责识别默认用户键以外的授权项。
  const acl_strategy_t extra_acl_strategy;

  // 保存外部原始身份，不随本地租户映射改变。
  const AuthInfo info;
  // 借用配置观察者，每次加载用户时取一次快照。
  const rgw::auth::ImplicitTenants& implicit_tenant_context;
  // 标明当前按哪个协议选择隐式租户开关。
  const rgw::auth::ImplicitTenants::implicit_tenant_flag_bits implicit_tenant_bit;

  // AuthInfo::acct_user updated with implicit tenant if necessary
  // 记录最终选中的本地用户键，用于所有者及调用者资源名。
  mutable rgw_user owner_acct_user;

  // account and policies are loaded by load_acct_info()
  // 查到现有用户后才尝试填充所属账号。
  mutable std::optional<RGWAccountInfo> account;
  // 存放本地用户及其组提供的身份策略。
  mutable std::vector<IAM::Policy> policies;

  // 在允许查询的键都未命中后尝试创建映射用户。
  virtual void create_account(const DoutPrefixProvider* dpp,
                              const rgw_user& acct_user,
                              bool implicit_tenant,
                              RGWUserInfo& user_info) const;          /* out */

public:
  // 接管附加权限回调，保留配置引用和协议位。
  RemoteApplier(CephContext* const cct,
                rgw::sal::Driver* driver,
                acl_strategy_t&& extra_acl_strategy,
                const AuthInfo& info,
		const rgw::auth::ImplicitTenants& implicit_tenant_context,
                rgw::auth::ImplicitTenants::implicit_tenant_flag_bits implicit_tenant_bit)
    : cct(cct),
      driver(driver),
      extra_acl_strategy(std::move(extra_acl_strategy)),
      info(info),
      implicit_tenant_context(implicit_tenant_context),
      implicit_tenant_bit(implicit_tenant_bit) {
  }

  // 根据加载后的账号或映射用户决定资源归属。
  ACLOwner get_aclowner() const override;
  // 合并原始用户、兼容用户键及后端额外规则给出的权限。
  uint32_t get_perms_from_aclspec(const DoutPrefixProvider* dpp, const aclspec_t& aclspec) const override;
  // 使用外部认证级别判断管理员资格。
  bool is_admin() const override;
  // 仅匹配用户型所有者，包括兼容的同名租户键。
  bool is_owner_of(const rgw_owner& o) const override;
  // 以完整控制掩码判定远端根身份。
  bool is_root() const override;
  // 使用远端用户及其显式或推导租户匹配策略主体。
  bool is_identity(const Principal& p) const override;

  // 返回外部认证赋予本次请求的权限范围。
  uint32_t get_perm_mask() const override { return info.perm_mask; }
  void to_str(std::ostream& out) const override;
  // 查找或创建本地映射，并保存最终用户键。
  auto load_acct_info(const DoutPrefixProvider* dpp) const -> std::unique_ptr<rgw::sal::User> override; /* out */
  // 将用户策略和 Keystone 条件追加到请求。
  void modify_request_state(const DoutPrefixProvider* dpp, req_state* s) const override;
  void write_ops_log_entry(rgw_log_entry& entry) const override;
  // 沿用认证后端给出的身份类型。
  uint32_t get_identity_type() const override { return info.acct_type; }

  // 以实际映射到的租户和用户构造调用者资源名。
  std::optional<rgw::ARN> get_caller_identity() const override;

  // 对外提供远端账号显示名。
  std::string get_acct_name() const override { return info.acct_name; }
  // 此接口始终返回空串，即使认证信息另存了子用户。
  std::string get_subuser() const override { return {}; }
  // 读取映射后的租户，需先完成本地用户加载。
  const std::string& get_tenant() const override {
    return owner_acct_user.tenant;
  }
  // 暴露映射用户所属的可选账号。
  const std::optional<RGWAccountInfo>& get_account() const override {
    return account;
  }

  // 让具体协议为远端身份绑定驱动和租户规则。
  struct Factory {
    virtual ~Factory() {}
    /* Providing r-value reference here is required intensionally. Callee is
     * thus disallowed to handle std::function in a way that could inhibit
     * the move behaviour (like forgetting about std::moving a l-value). */
    // 按请求及外部身份创建应用对象并接收额外授权回调。
    virtual aplptr_t create_apl_remote(CephContext* cct,
                                       const req_state* s,
                                       acl_strategy_t&& extra_acl_strategy,
                                       const AuthInfo &info) const = 0;
  };
};


/* rgw::auth::LocalApplier targets those auth engines that base on the data
 * enclosed in the rgw::sal::User->RGWUserInfo control structure. As a side effect of doing
 * the authentication process, they must have it loaded. Leveraging this is
 * a way to avoid unnecessary calls to underlying RADOS store. */
// 使用已加载的本地用户完成权限判断和请求初始化。
class LocalApplier : public IdentityApplier {
  // 本地授权与其他身份共用同一访问控制列表格式。
  using aclspec_t = rgw::auth::Identity::aclspec_t;

protected:
  // 用户句柄移交后仍保留只读资料用于鉴权。
  const RGWUserInfo user_info;
  // 在常量加载接口中也可把唯一句柄交给请求。
  mutable std::unique_ptr<rgw::sal::User> user;
  // 有账号时资源归属和主体匹配会使用它。
  const std::optional<RGWAccountInfo> account;
  // 用户及其组的策略将在应用阶段追加到请求。
  const std::vector<IAM::Policy> policies;
  // 子用户名用于缩小权限和匹配主体后缀。
  const std::string subuser;
  // 无效哨兵值表示需要从用户资料推导权限。
  uint32_t perm_mask;
  // 保存标识供操作记录关联本次凭证。
  const std::string access_key_id;

  // 区分主用户、已知子用户和不存在的子用户。
  uint32_t get_perm_mask(const std::string& subuser_name,
                         const RGWUserInfo &uinfo) const;

public:
  // 未选择子用户时采用空串。
  static const std::string NO_SUBUSER;
  // 无密钥认证时可传空标识。
  static const std::string NO_ACCESS_KEY;

  // 保存用户快照并接管句柄，允许调用方显式指定权限。
  LocalApplier(CephContext* const cct,
               std::unique_ptr<rgw::sal::User> user,
               std::optional<RGWAccountInfo> account,
               std::vector<IAM::Policy> policies,
               std::string subuser,
               const std::optional<uint32_t>& perm_mask,
               const std::string access_key_id);

  // 账号成员创建的资源以所属账号为所有者。
  ACLOwner get_aclowner() const override;
  // 合并用户和所属账号两种键对应的授权项。
  uint32_t get_perms_from_aclspec(const DoutPrefixProvider* dpp, const aclspec_t& aclspec) const override;
  // 本地管理员或系统用户均满足管理员判断。
  bool is_admin() const override;
  // 根据目标键类型核对个人或账号所有权。
  bool is_owner_of(const rgw_owner& o) const override;
  // 账号成员按身份类型判断，独立用户按权限判断。
  bool is_root() const override;
  // 支持通配、账号和带路径的用户主体。
  bool is_identity(const Principal& p) const override;
  // 返回本次凭证生效的掩码。
  uint32_t get_perm_mask() const override {
    // 只有缺少有效覆盖值才查子用户权限，显式零值仍有效。
    if (this->perm_mask == RGW_PERM_INVALID) {
      return get_perm_mask(subuser, user_info);
    } else {
      return this->perm_mask;
    }
  }
  void to_str(std::ostream& out) const override;
  // 仅可移交一次已加载的用户句柄。
  auto load_acct_info(const DoutPrefixProvider* dpp) const -> std::unique_ptr<rgw::sal::User> override; /* out */
  // 写入用户条件及预先加载的身份策略。
  void modify_request_state(const DoutPrefixProvider* dpp, req_state* s) const override;
  // 保留本地用户资料记录的类型。
  uint32_t get_identity_type() const override { return user_info.type; }

  // 按账号归属及用户类型组合调用者资源名。
  std::optional<rgw::ARN> get_caller_identity() const override {
    bool has_account_id = !user_info.account_id.empty();
    // 未加入账号时用租户填充资源名的账号段。
    std::string acct = has_account_id ? user_info.account_id : user_info.user_id.tenant;
    // 根用户使用专用资源段，不附加用户名。
    if(user_info.type == TYPE_ROOT) {
      return rgw::ARN("", "root", acct, true);
    }

    // 账号用户采用显示名，独立用户采用本地标识。
    std::string username = has_account_id ? user_info.display_name : user_info.user_id.id;
    // 空路径补上根目录分隔符。
    std::string path = user_info.path.empty() ? "/" : user_info.path;
    return rgw::ARN(string_cat_reserve(path, username), "user", acct, true);
  }

  // 此接口不从本地资料推导账号名。
  std::string get_acct_name() const override { return {}; }
  // 返回当前凭证选中的子用户。
  std::string get_subuser() const override { return subuser; }
  // 直接使用本地用户键的租户。
  const std::string& get_tenant() const override {
    return user_info.user_id.tenant;
  }
  // 账号信息在用户句柄移交后仍可借用。
  const std::optional<RGWAccountInfo>& get_account() const override {
    return account;
  }

  void write_ops_log_entry(rgw_log_entry& entry) const override;

  // 将本地身份的构造与协议特定的包装逻辑隔离。
  struct Factory {
    virtual ~Factory() {}
    // 工厂接管已加载的用户及策略，同时接收代入身份标志。
    virtual aplptr_t create_apl_local(CephContext* cct,
                                      const req_state* s,
                                      std::unique_ptr<rgw::sal::User> user,
                                      std::optional<RGWAccountInfo> account,
                                      std::vector<IAM::Policy> policies,
                                      const std::string& subuser,
                                      const std::optional<uint32_t>& perm_mask,
                                      const std::string& access_key_id,
                                      bool is_impersonating) const = 0;
    };
};

// 将角色定义和临时令牌组合成一次角色会话身份。
class RoleApplier : public IdentityApplier {
public:
  // 保存角色自身的归属和策略，不含会话限制。
  struct Role {
    // 稳定角色标识用于组合会话的用户条件。
    std::string id;
    // 角色名用于匹配角色及会话主体。
    std::string name;
    // 角色路径作为资源名的一部分。
    std::string path;
    // 无账号时用角色租户限定策略范围。
    std::string tenant;
    // 可选所属账号决定角色资源归属。
    std::optional<RGWAccountInfo> account;
    // 逐项保存内联策略正文。
    std::vector<std::string> inline_policies;
    // 托管策略以资源名引用，应用时再解析。
    std::vector<std::string> managed_policies;
  };
  // 这些字段随临时凭证传入，只描述当前会话。
  struct TokenAttrs {
    // 令牌关联的用户键，用于取得操作句柄。
    rgw_user user_id;
    // 会话策略单独求值，不混入角色身份策略。
    std::string token_policy;
    // 会话名用于区分同一角色的不同会话。
    std::string role_session_name;
    // 原始声明将追加到请求的令牌声明列表。
    std::vector<std::string> token_claims;
    // 签发时间直接作为策略条件值。
    std::string token_issued_at;
    // 主体标签按条件键和值成对保存。
    std::vector<std::pair<std::string, std::string>> principal_tags;
  };
protected:
  // 保存构造时传入的网关上下文。
  CephContext* const cct;
  // 通过驱动取得令牌用户的操作句柄。
  rgw::sal::Driver* driver;
  // 本次认证使用的角色定义副本。
  Role role;
  // 本次认证使用的会话属性副本。
  TokenAttrs token_attrs;

public:

  // 复制角色和令牌属性，使身份不依赖调用方的临时对象。
  RoleApplier(CephContext* const cct,
               rgw::sal::Driver* driver,
               const Role& role,
               const TokenAttrs& token_attrs)
    : cct(cct),
      driver(driver),
      role(role),
      token_attrs(token_attrs) {}

  // 有账号时归账号，否则归令牌用户。
  ACLOwner get_aclowner() const override;
  // 角色不直接从访问控制列表取得授权位。
  uint32_t get_perms_from_aclspec(const DoutPrefixProvider* dpp, const aclspec_t& aclspec) const override {
    return 0;
  }
  // 扮演角色不会自动成为管理员。
  bool is_admin() const override {
    return false;
  }
  // 按角色归属核对账号或令牌用户。
  bool is_owner_of(const rgw_owner& o) const override;
  // 角色会话不具有根身份。
  bool is_root() const override {
    return false;
  }
  // 区分角色主体、具体会话和兼容的联合用户。
  bool is_identity(const Principal& p) const override;
  // 角色的传统权限掩码为空，身份策略另行加载。
  uint32_t get_perm_mask() const override {
    return RGW_PERM_NONE; 
  }
  void to_str(std::ostream& out) const override;
  // 仅取得令牌用户句柄，不在这里加载用户策略。
  auto load_acct_info(const DoutPrefixProvider* dpp) const -> std::unique_ptr<rgw::sal::User> override; /* out */
  // 使策略求值按角色身份处理。
  uint32_t get_identity_type() const override { return TYPE_ROLE; }

  // 生成包含角色路径和会话名的 STS 调用者资源名。
  std::optional<rgw::ARN> get_caller_identity() const override {
    rgw::Partition partition = rgw::Partition::aws;
    rgw::Service service = rgw::Service::sts;
    std::string acct;
    // 所属账号标识缺失或为空时改用角色租户。
    if (role.account && !role.account->id.empty()) {
      acct = role.account->id;
    } else {
      acct = role.tenant;
    }
    // 用斜杠将角色名和本次会话名分开。
    std::string resource = "assumed-role" + role.path + role.name + "/" + token_attrs.role_session_name;

    return rgw::ARN(partition, service, "", acct, resource);
  }

  // 角色不通过此接口提供账号名。
  std::string get_acct_name() const override { return {}; }
  // 会话名不作为子用户名返回。
  std::string get_subuser() const override { return {}; }
  // 身份租户来自角色定义。
  const std::string& get_tenant() const override { return role.tenant; }
  // 返回角色所属的账号记录。
  const std::optional<RGWAccountInfo>& get_account() const override {
    return role.account;
  }
  void write_ops_log_entry(rgw_log_entry& entry) const override;

  // 分别安装角色策略、会话策略和令牌条件。
  void modify_request_state(const DoutPrefixProvider* dpp, req_state* s) const override;

  // 由协议工厂选择角色应用对象的具体包装方式。
  struct Factory {
    virtual ~Factory() {}
    // 构造时一并传入角色、令牌和代入身份标志。
    virtual aplptr_t create_apl_role( CephContext* cct,
                                      const req_state* s,
                                      Role role,
                                      TokenAttrs token_attrs,
                                      bool is_impersonating) const = 0;
    };
};

// 服务主体只按服务标识匹配，不依赖用户存储。
class ServiceIdentity : public Identity {
  // 保存策略中需要精确匹配的服务名称。
  const std::string service_id;
public:
  // 复制服务名，避免依赖调用者字符串的生命周期。
  ServiceIdentity(const std::string& s) : service_id(s) {}
  virtual ~ServiceIdentity() = default;

  // 服务不提供新建资源的用户所有者。
  ACLOwner get_aclowner() const override {
    return {};
  }

  // 服务不从用户授权列表取得权限。
  uint32_t get_perms_from_aclspec(const DoutPrefixProvider* dpp, const aclspec_t& aclspec) const override {
    return RGW_PERM_NONE;
  }

  // 服务身份不具备管理员资格。
  bool is_admin() const override {
    return false;
  }

  // 不将服务识别成任何用户或账号所有者。
  bool is_owner_of(const rgw_owner& o) const override {
    return false;
  }

  // 服务没有用户级权限掩码。
  uint32_t get_perm_mask() const override {
    return RGW_PERM_NONE;
  }

  virtual void to_str(std::ostream& out) const override {
    out << "rgw::auth::ServiceIdentity(id=" << service_id << ")";
  }

  // 主体类型和服务名必须同时一致。
  bool is_identity(const Principal& p) const override {
    return p.is_service() && p.get_service() == service_id;
  }

  // 服务通过通用网关身份类型参与判断。
  uint32_t get_identity_type() const override {
    return TYPE_RGW;
  }

  // 服务不返回调用者资源名。
  std::optional<rgw::ARN> get_caller_identity() const override {
    return std::nullopt;
  }

  // 服务没有关联的账号名称。
  std::string get_acct_name() const override {
    return {};
  }

  // 服务没有子用户。
  std::string get_subuser() const override {
    return {};
  }

  // 静态空串保证返回的租户引用持续有效。
  const std::string& get_tenant() const override {
    static const std::string no_tenant;
    return no_tenant;
  }

  // 共享空可选值表示服务没有所属账号。
  const std::optional<RGWAccountInfo>& get_account() const override {
    static constexpr std::optional<RGWAccountInfo> no_account;
    return no_account;
  }

  // 服务不能作为根用户。
  bool is_root() const override {
    return false;
  }
};

/* The anonymous abstract engine. */
// 由协议判定匿名方式是否适用，再按本地身份应用。
class AnonymousEngine : public Engine {
  // 为本地身份工厂提供网关上下文。
  CephContext* const cct;
  // 借用协议提供的工厂构造匿名用户身份。
  const rgw::auth::LocalApplier::Factory* const apl_factory;

public:
  // 构造时绑定协议所用的本地身份工厂。
  AnonymousEngine(CephContext* const cct,
                  const rgw::auth::LocalApplier::Factory* const apl_factory)
    : cct(cct),
      apl_factory(apl_factory) {
  }

  // 提供策略栈中识别匿名引擎的名称。
  const char* get_name() const noexcept override {
    return "rgw::auth::AnonymousEngine";
  }

  // 适用时返回匿名身份，仍需后续操作鉴权。
  Engine::result_t authenticate(const DoutPrefixProvider* dpp, const req_state* s, optional_yield y) const override final;

protected:
  // 默认允许尝试匿名认证，具体协议可收紧条件。
  virtual bool is_applicable(const req_state*) const noexcept {
    return true;
  }
};

// A Principal-only identity disconnected from any backends for use in
// testing and utilities.
class PrincipalIdentity : public Identity {
  const Principal id;
public:

  explicit PrincipalIdentity(Principal&& id) : id(std::move(id)) {}

  // These exist to meet the interface requirement but are
  // unimplemented and will `abort()`.
  ACLOwner get_aclowner() const override;
  uint32_t get_perms_from_aclspec(const DoutPrefixProvider* dpp, const aclspec_t& aclspec) const override;
  bool is_admin() const override;
  bool is_owner_of(const rgw_owner& owner) const override;
  bool is_root() const override;
  uint32_t get_perm_mask() const override;
  std::string get_acct_name() const override;
  std::string get_subuser() const override;
  const std::string& get_tenant() const override;
  const std::optional<RGWAccountInfo>& get_account() const override;
  void to_str(std::ostream& out) const override;

  // Predict whether the server would consider this identity to match a
  // policy principal `p`, mirroring the structural matching in
  // rgw::auth::LocalApplier::is_identity (users) and
  // RoleApplier::is_identity (roles and assumed-role sessions) as far as
  // the tool's Principal-only identity model allows.
  bool is_identity(const Principal& p) const override;

  // A role or an assumed-role session evaluates trust policies
  // through the TYPE_ROLE branch of Statement::eval_principal;
  // reflect that so rather than always reporting TYPE_RGW.
  uint32_t get_identity_type() const override;
  std::optional<rgw::ARN> get_caller_identity() const override;
};


} /* namespace auth */
} /* namespace rgw */

template <> struct fmt::formatter<rgw::auth::Identity> : ostream_formatter {};

// 按完整用户键查询权限位，未命中时返回零。
uint32_t rgw_perms_from_aclspec_default_strategy(
  const std::string& uid,
  const rgw::auth::Identity::aclspec_t& aclspec,
  const DoutPrefixProvider *dpp);
