// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <string>
#include <vector>

#include <errno.h>
#include <fnmatch.h>

#include "rgw_b64.h"

#include "common/errno.h"
#include "common/ceph_json.h"
#include "include/types.h"
#include "include/str_list.h"

#include "rgw_common.h"
#include "rgw_keystone.h"
#include "rgw_keystone_scope.h"
#include "rgw_auth_keystone.h"
#include "rgw_rest_s3.h"
#include "rgw_auth_s3.h"

#include "common/ceph_crypto.h"
#include "common/Cond.h"

#define dout_subsys ceph_subsys_rgw

using namespace std;

namespace rgw {
namespace auth {
namespace keystone {

// 判断当前请求是否具备走 Keystone 令牌认证的基本条件。
bool
TokenEngine::is_applicable(const std::string& token) const noexcept
{
  // 空令牌或未配置服务地址时让策略栈尝试其他引擎。
  return ! token.empty() && ! cct->_conf->rgw_keystone_url.empty();
}

// 验证指定令牌，区分远端拒绝和传输或解析失败。
boost::optional<TokenEngine::token_envelope_t>
TokenEngine::get_from_keystone(const DoutPrefixProvider* dpp,
                               const std::string& token,
                               bool allow_expired,
                               optional_yield y) const
{
  /* Unfortunately, we can't use the short form of "using" here. It's because
   * we're aliasing a class' member, not namespace. */
  using RGWValidateKeystoneToken = \
    rgw::keystone::Service::RGWValidateKeystoneToken;

  // 将重试标志放在跳转点之前，避免重建请求时丢失次数限制。
  bool admin_token_retried = false;

// 重试从这里重新创建响应缓冲区和 HTTP 请求。
admin_token_retry:

  /* The container for plain response obtained from Keystone. It will be
   * parsed token_envelope_t::parse method. */
  // 每次尝试独立接收正文，避免拼入上一次的错误响应。
  ceph::bufferlist token_body_bl;
  // 先绑定接收缓冲区，待过期选项确定后再设置完整地址。
  RGWValidateKeystoneToken validate(cct, "GET", "", &token_body_bl);

  // 从配置取得服务根地址供拼接验证路径。
  std::string url = config.get_endpoint_url();
  // 缺少端点时抛出参数错误，策略层将整数异常转成认证失败。
  if (url.empty()) {
    throw -EINVAL;
  }

  // 使用第三版令牌验证接口。
  url.append("v3/auth/tokens");

  // 仅获准查询过期用户令牌时才加入该选项。
  if (allow_expired) {
    url.append("?allow_expired=1");
  }

  // 两种模式都把待核验的令牌放在主体头中。
  validate.append_header("X-Subject-Token", token);

  std::string admin_token;
  // 记录管理令牌是否来自缓存，供收到未授权响应时决定是否重试。
  bool admin_token_cached = false;
  // 普通查询也先取管理令牌，传入协程上下文供远端调用等待。
  int ret = rgw::keystone::Service::get_admin_token(dpp, token_cache, config,
                                                    y, admin_token, admin_token_cached);
  // 此路径把获取管理令牌失败统一映射为参数错误。
  if (ret < 0) {
    throw -EINVAL;
  }

  // 允许过期时用管理令牌授权查询，避免要求过期令牌自行认证。
  if (allow_expired) {
    validate.append_header("X-Auth-Token", admin_token);
  } else {
    // 常规模式由待验证的令牌自身授权。
    validate.append_header("X-Auth-Token", token);
  }

  // 验证材料都在请求头中，GET 不发送正文。
  validate.set_send_length(0);

  // 使用包含本轮过期选项的完整地址。
  validate.set_url(url);

  // 等待本次 HTTP 处理返回后再分别检查状态码和调用返回值。
  ret = validate.process(dpp, y);

  /* Detect Keystone rejection earlier than during the token parsing.
   * Although failure at the parsing phase doesn't impose a threat,
   * this allows to return proper error code (EACCESS instead of EINVAL
   * or similar) and thus improves logging. */

  /* If admin token is invalid we should expire it from the cache and
     try one last time without the cache. */
  // 先识别未授权响应，避免把错误正文当作令牌解析。
  bool admin_token_unauthorized = (validate.get_http_status() ==
    RGWValidateKeystoneToken::HTTP_STATUS_UNAUTHORIZED);

  // 触发条件只看 401 和管理令牌缓存命中，普通自验证也可能进入。
  if (admin_token_unauthorized && admin_token_cached) {
    ldpp_dout(dpp, 20) << "invalidating admin_token cache due to 401" << dendl;
    // 清除管理令牌缓存，让下一次获取有机会刷新凭据。
    token_cache.invalidate_admin(dpp);

    // 同一轮验证最多回到请求构造点一次。
    if (!admin_token_retried) {
      ldpp_dout(dpp, 20) << "retrying with uncached admin_token" << dendl;
      // 跳转前标记已重试，重复的 401 将继续走失败分支。
      admin_token_retried = true;
      goto admin_token_retry;
    }
  }

  /* If admin token is invalid or token supplied by client is non-existent. */
  // 最终的 401 或 404 都表示本次查询没有可用身份。
  if (admin_token_unauthorized || validate.get_http_status() ==
        RGWValidateKeystoneToken::HTTP_STATUS_NOTFOUND) {
    ldpp_dout(dpp, 5) << "Failed keystone auth from " << url << " with "
                  << validate.get_http_status() << dendl;
    return boost::none;
  }
  // throw any other http or connection errors
  // 其他调用错误保留负值，由外层策略处理。
  if (ret < 0) {
    throw ret;
  }

  ldpp_dout(dpp, 20) << "received response status=" << validate.get_http_status()
                    << ", body=" << std::string_view{token_body_bl.c_str(), token_body_bl.length()}
                    << dendl;

  TokenEngine::token_envelope_t token_body;
  // 以原令牌和本次响应解析项目、用户、角色及有效期。
  ret = token_body.parse(dpp, token, token_body_bl);
  // 解析失败不能把部分填充的身份交给缓存。
  if (ret < 0) {
    throw ret;
  }

  // 此处只完成远端查询，过期与角色准入由调用方决定。
  return token_body;
}

// 将 Swift 令牌中的项目归属与用户身份分别交给远端应用器。
TokenEngine::auth_info_t
TokenEngine::get_creds_info(const TokenEngine::token_envelope_t& token
                           ) const noexcept
{
  using acct_privilege_t = rgw::auth::RemoteApplier::AuthInfo::acct_privilege_t;
  std::vector<std::string> role_names;

  /* Check whether the user has an admin status. */
  // 默认普通账户，只有符合条件的管理员角色才能提升等级。
  acct_privilege_t level = acct_privilege_t::IS_PLAIN_ACCT;
  // 遍历全部角色以保留完整名称，即使已发现管理员也不提前退出。
  for (const auto& role : token.roles) {
    role_names.push_back(role.name);
    // 同一角色兼具系统读取标志时不凭它授予管理员等级。
    if (role.is_admin && !role.is_system_reader) {
      level = acct_privilege_t::IS_ADMIN_ACCT;
    }
  }

  /* Role-tier cap: read-only when every granting role is a
   * project_reader, no implicit permissions at all when every granting
   * role is implicit_deny, full control otherwise. */
  // 采用已匹配角色中最高的权限档位，只有隐式拒绝角色时掩码为零。
  const uint32_t perm_mask = token.effective_perm_mask();

  /* Build keystone scope info if ops logging is enabled */
  // 按日志配置提取可选的 Keystone 作用域信息。
  auto keystone_scope = rgw::keystone::build_scope_info(cct, token);

  // 使用项目 ID 和名称作为建议账户，另行保留实际用户标识。
  return auth_info_t {
    /* Suggested account name for the authenticated user. */
    rgw_user(token.get_project_id()),
    /* User's display name (aka real name). */
    token.get_project_name(),
    /* Keystone doesn't support RGW's subuser concept, so perm_mask is FULL_CONTROL for
     * regular users. The project_reader cap above is the sole exception. */
    perm_mask,
    level,
    // Swift 令牌没有 S3 访问键和 RGW 子用户。
    rgw::auth::RemoteApplier::AuthInfo::NO_ACCESS_KEY,
    rgw::auth::RemoteApplier::AuthInfo::NO_SUBUSER,
    token.get_user_name(),
    TYPE_KEYSTONE,
    // 远端应用器随后将角色名转成小写，逐项写入策略环境的 keystone:role。
    std::move(keystone_scope),
    std::move(role_names),
    token.get_user_id()
  };
}

// 按 Swift ACL 使用的项目与用户分隔格式生成精确查找键。
static inline const std::string
make_spec_item(const std::string& tenant, const std::string& id)
{
  return tenant + ":" + id;
}

// 为当前身份预生成 ACL 候选项，实际权限在访问资源时计算。
TokenEngine::acl_strategy_t
TokenEngine::get_acl_strategy(const TokenEngine::token_envelope_t& token) const
{
  /* The primary identity is constructed upon UUIDs. */
  // 用项目和用户的稳定 ID 组成主匹配项。
  const auto& tenant_uuid = token.get_project_id();
  const auto& user_uuid = token.get_user_id();

  /* For Keystone v2 an alias may be also used. */
  // 同时保留按名称书写的旧 ACL 匹配方式。
  const auto& tenant_name = token.get_project_name();
  const auto& user_name = token.get_user_name();

  /* Construct all possible combinations including Swift's wildcards. */
  // 精确项只配对两个 ID 或两个名称，不交叉混用。
  const std::array<std::string, 6> allowed_items = {
    make_spec_item(tenant_uuid, user_uuid),
    make_spec_item(tenant_name, user_name),

    /* Wildcards. */
    // 项目侧固定时匹配该项目的所有用户。
    make_spec_item(tenant_uuid, "*"),
    make_spec_item(tenant_name, "*"),
    // 用户侧固定时允许项目通配。
    make_spec_item("*", user_uuid),
    make_spec_item("*", user_name),
  };

  /* Lambda will obtain a copy of (not a reference to!) allowed_items. */
  // 按值捕获候选键和角色，使身份在认证返回后仍可查询 ACL。
  return [allowed_items, token_roles=token.roles](const rgw::auth::Identity::aclspec_t& aclspec) {
    // 每次检查从零开始，避免沿用上一份资源的授权。
    uint32_t perm = 0;

    // 逐项查询预先展开的六个键，通配符在这里也是键的一部分。
    for (const auto& allowed_item : allowed_items) {
      const auto iter = aclspec.find(allowed_item);

      // 合并所有命中项的权限位，不在首次命中时停止。
      if (std::end(aclspec) != iter) {
        perm |= iter->second;
      }
    }

    // 额外检查令牌角色，即使 ACL 中没有匹配项也会执行。
    for (const auto& r : token_roles) {
      // 系统读取标志还须与同一角色的管理员标志同时成立。
      if (r.is_system_reader) {
        if (r.is_admin) {    /* system scope reader persona */
          /*
           * Because system reader defeats permissions,
           * we don't even look at the aclspec.
           */
          // 只追加读位，保留前面已匹配的其他权限。
          perm |= RGW_OP_TYPE_READ;
        }
      }
    }

    // 远端应用器将这些权限与按账户标识匹配的默认 ACL 权限按位合并。
    return perm;
  };
}

// 优先复用用户令牌，未命中时再按服务令牌和角色规则验证。
TokenEngine::result_t
TokenEngine::authenticate(const DoutPrefixProvider* dpp,
                          const std::string& token,
                          const std::string& service_token,
                          const req_state* const s,
                          optional_yield y) const
{
  // 默认不允许过期，服务令牌验证成功后才改变本次查询。
  bool allow_expired = false;
  // 缓存命中和远端查询都提供可供应用的令牌副本。
  boost::optional<TokenEngine::token_envelope_t> t;

  /* This will be initialized on the first call to this method. In C++11 it's
   * also thread-safe. */
  // 首次进入时固定这组角色配置，后续请求复用同一份列表。
  static const struct RolesCacher {
    // 分别读取各档角色模式，保留分类所需的独立集合。
    explicit RolesCacher(CephContext* const cct) {
      get_str_vec(cct->_conf->rgw_keystone_accepted_roles, plain);
      get_str_vec(cct->_conf->rgw_keystone_accepted_admin_roles, admin);
      get_str_vec(cct->_conf->rgw_keystone_accepted_reader_roles, system_reader);
      get_str_vec(cct->_conf->rgw_keystone_accepted_project_reader_roles, project_reader);
      get_str_vec(cct->_conf->rgw_keystone_implicit_deny_roles, implicit_deny);

      // 把可单独准入的角色合入普通集合，系统读取列表不在此合并。
      plain.insert(std::end(plain), std::begin(admin), std::end(admin));
      plain.insert(std::end(plain), std::begin(project_reader), std::end(project_reader));
      plain.insert(std::end(plain), std::begin(implicit_deny), std::end(implicit_deny));
    }

    // 汇总可接受的角色模式。
    std::vector<std::string> plain;
    // 管理员模式还决定账户等级。
    std::vector<std::string> admin;
    // 系统读取模式用于额外标记匹配角色。
    std::vector<std::string> system_reader;
    // 项目读取模式对应读取数据与读取 ACL 的权限档位。
    std::vector<std::string> project_reader;
    // 隐式拒绝模式允许建立身份，单独匹配时权限掩码为零。
    std::vector<std::string> implicit_deny;
  } roles(cct);

  // 服务令牌有独立的角色准入名单。
  static const struct ServiceTokenRolesCacher {
    // 仅在首次调用时解析服务角色配置。
    explicit ServiceTokenRolesCacher(CephContext* const cct) {
      get_str_vec(cct->_conf->rgw_keystone_service_token_accepted_roles, plain);
    }

    // 此列表只用于判断能否允许过期用户令牌。
    std::vector<std::string> plain;
  } service_token_roles(cct);

  // 引擎不适用时返回普通失败，不强制终止整个 Swift 策略。
  if (! is_applicable(token)) {
    return result_t::deny();
  }

  /* Token ID is a legacy of supporting the service-side validation
   * of PKI/PKIz token type which are already-removed-in-OpenStack.
   * The idea was to bury in cache only a short hash instead of few
   * kilobytes. RadosGW doesn't do the local validation anymore. */
  // 用户令牌的缓存键与后续写入使用同一种转换。
  const auto& token_id = rgw_get_token_id(token);
  ldpp_dout(dpp, 20) << "token_id=" << token_id << dendl;

  /* Check cache first. */
  // 缓存查找已剔除过期项，返回此前完成角色分类的副本。
  t = token_cache.find(token_id);
  // 命中直接应用用户身份，随请求携带的服务令牌不会再被检查。
  if (t) {
    ldpp_dout(dpp, 20) << "cached token.project.id=" << t->get_project_id()
                   << dendl;
    // 每次请求重新创建装饰器，以便使用当前路径中的账户。
    auto apl = apl_factory->create_apl_remote(cct, s, get_acl_strategy(*t),
                                              get_creds_info(*t));
    // 将身份移交策略，尚未执行具体操作的授权检查。
    return result_t::grant(std::move(apl));
  }

  /* We have a service token and a token so we verify the service
   * token and if it's invalid the request is invalid. If it's valid
   * we allow an expired token to be used when doing lookup in Keystone.
   * We never get to this if the token is in the cache. */
  // 只有功能开启且请求携带服务令牌才进入附加验证。
  if (g_conf()->rgw_keystone_service_token_enabled && ! service_token.empty()) {
    boost::optional<TokenEngine::token_envelope_t> st;

    // 使用服务令牌自身的标识查询独立缓存。
    const auto& service_token_id = rgw_get_token_id(service_token);
    ldpp_dout(dpp, 20) << "service_token_id=" << service_token_id << dendl;

    /* Check cache for service token first. */
    // 服务缓存只复用先前通过服务角色检查的有效令牌。
    st = token_cache.find_service(service_token_id);
    // 命中即可放宽本次用户令牌的过期检查。
    if (st) {
      ldpp_dout(dpp, 20) << "cached service_token.project.id=" << st->get_project_id()
                     << dendl;

      /* We found the service token in the cache so we allow using an expired
       * token for this request. */
      allow_expired = true;
      ldpp_dout(dpp, 20) << "allowing expired tokens because service_token_id="
                     << service_token_id
                     << " was found in cache" << dendl;
    } else {
      /* Service token was not found in cache. Go to Keystone for validating
       * the token. The allow_expired here must always be false. */
      // 服务令牌自身不能借用过期许可。
      ceph_assert(allow_expired == false);
      // 未命中时按普通验证方式查询服务令牌。
      st = get_from_keystone(dpp, service_token, allow_expired, y);

      // 远端未返回服务身份时以访问拒绝结束本引擎尝试。
      if (! st) {
        return result_t::deny(-EACCES);
      }

      /* Verify expiration of service token. */
      // 即使随后允许用户令牌过期，服务令牌本身也必须有效。
      if (st->expired()) {
        ldpp_dout(dpp, 0) << "got expired service token: " << st->get_project_name()
                       << ":" << st->get_user_name()
                       << " expired " << st->get_expires() << dendl;
        return result_t::deny(-EPERM);
      }

      /* Check for necessary roles for service token. */
      // 逐一尝试允许的服务角色模式，任一匹配即可结束查找。
      for (const auto& role : service_token_roles.plain) {
        // 只使用服务令牌的角色决定过期许可。
        if (st->has_role(role) == true) {
          /* Service token is valid so we allow using an expired token for
           * this request. */
          ldpp_dout(dpp, 20) << "allowing expired tokens because service_token_id="
                         << service_token_id
                         << " is valid, role: "
                         << role << dendl;
          // 先记录本次许可，再缓存通过角色检查的服务令牌。
          allow_expired = true;
          token_cache.add_service(service_token_id, *st);
          // 一项命中已足够，无需再遍历其他模式。
          break;
        }
      }

      // 未匹配任何角色时直接失败，不忽略所附的服务令牌。
      if (!allow_expired) {
        ldpp_dout(dpp, 0) << "service token user does not hold a matching role; required roles: "
                  << g_conf()->rgw_keystone_service_token_accepted_roles << dendl;
        return result_t::deny(-EPERM);
      }
    }
  }

  /* Token not in cache. Go to the Keystone for validation. This happens even
   * for the legacy PKI/PKIz token types. That's it, after the PKI/PKIz
   * RadosGW-side validation has been removed, we always ask Keystone. */
  // 服务令牌只能改变查询选项，仍要向 Keystone 核验用户本人。
  t = get_from_keystone(dpp, token, allow_expired, y);
  // 用户令牌未获确认时不构造远端身份。
  if (! t) {
    return result_t::deny(-EACCES);
  }
  // 先按模式标注角色并计算最高权限档位，后面复用准入结果。
  t->update_roles(roles.plain, roles.admin, roles.system_reader,
                  roles.project_reader, roles.implicit_deny);

  /* Verify expiration. */
  // 检查返回的用户令牌是否已到期。
  if (t->expired()) {
    // 已验证的服务身份可以让过期用户令牌继续接受角色检查。
    if (allow_expired) {
      ldpp_dout(dpp, 20) << "allowing expired token: " << t->get_project_name()
                    << ":" << t->get_user_name()
                    << " expired: " << t->get_expires()
                    << " because of valid service token" << dendl;
    } else {
      // 没有过期许可时以权限错误退出，不写入用户缓存。
      ldpp_dout(dpp, 0) << "got expired token: " << t->get_project_name()
                    << ":" << t->get_user_name()
                    << " expired: " << t->get_expires() << dendl;
      return result_t::deny(-EPERM);
    }
  }


  /**
   * Reject a token that holds no accepted role. Admission was computed in
   * update_roles().
   */
  // 没有匹配档位才拒绝，存在零权限档位仍可通过认证。
  if(!t->admitted()) {
    ldpp_dout(dpp, 0) << "user does not hold a matching role; required roles: "
                 << g_conf()->rgw_keystone_accepted_roles << dendl;
    return result_t::deny(-EPERM);
  }

  /* If this token was an allowed expired token because we got a
    * service token we need to update the expiration before we cache it. */
  // 只要允许过期就改写缓存期限，即使原令牌尚未过期。
  if (allow_expired) {
    // 以当前整秒为基准，配置的秒数不叠加到原到期时间。
    time_t now = ceph_clock_now().sec();
    time_t new_expires = now + g_conf()->rgw_keystone_expired_token_cache_expiration;
    ldpp_dout(dpp, 20) << "updating expiration of allowed expired token"
                        << " from old " << t->get_expires() << " to now " << now << " + "
                        << g_conf()->rgw_keystone_expired_token_cache_expiration
                        << " secs = "
                        << new_expires << dendl;
    // 修改的是待缓存的本地令牌副本。
    t->set_expires(new_expires);
  }
  ldpp_dout(dpp, 0) << "validated token: " << t->get_project_name()
            << ":" << t->get_user_name()
            << " expires: " << t->get_expires() << dendl;
  // 缓存通过准入的用户信息，后续命中可跳过服务令牌查询。
  token_cache.add(token_id, *t);
  // 把延迟执行的 ACL 匹配器和项目身份一起交给 Swift 工厂。
  auto apl = apl_factory->create_apl_remote(cct, s, get_acl_strategy(*t),
                                                get_creds_info(*t));
  // 成功结果由策略层继续加载操作用户并写入请求。
  return result_t::grant(std::move(apl));
}


/*
 * Try to validate S3 auth against keystone s3token interface
 */
// 让 Keystone 验证 S3 签名，按响应区分签名错误与未知访问键。
std::pair<boost::optional<rgw::keystone::TokenEnvelope>, int>
EC2Engine::get_from_keystone(const DoutPrefixProvider* dpp, const std::string_view& access_key_id,
                             const std::string& string_to_sign,
                             const std::string_view& signature,
                             optional_yield y) const
{
  /* prepare keystone url */
  // 从配置取得服务地址，签名验证使用专门的 S3 端点。
  std::string keystone_url = config.get_endpoint_url();
  // 无法构造端点时以参数错误中止本次引擎调用。
  if (keystone_url.empty()) {
    throw -EINVAL;
  }

  // 将签名材料提交给第三版 S3 令牌接口。
  keystone_url.append("v3/s3tokens");

  /* get authentication token for Keystone. */
  std::string admin_token;
  bool admin_token_cached = false;
  // 获取用于授权网关调用的管理令牌，本路径没有按缓存状态重试的分支。
  int ret = rgw::keystone::Service::get_admin_token(dpp, token_cache, config,
                                                    y, admin_token, admin_token_cached);
  // 获取失败时保留服务返回的错误码并抛给策略层。
  if (ret < 0) {
    ldpp_dout(dpp, 2) << "s3 keystone: cannot get token for keystone access"
                  << dendl;
    throw ret;
  }

  using RGWValidateKeystoneToken
    = rgw::keystone::Service::RGWValidateKeystoneToken;

  /* The container for plain response obtained from Keystone. It will be
   * parsed token_envelope_t::parse method. */
  ceph::bufferlist token_body_bl;
  // 用 POST 提交凭据，响应正文由局部缓冲区接收。
  RGWValidateKeystoneToken validate(cct, "POST", keystone_url, &token_body_bl);

  /* set required headers for keystone request */
  // 管理令牌授权本次服务调用，客户端签名另放在 JSON 正文中。
  validate.append_header("X-Auth-Token", admin_token);
  validate.append_header("Content-Type", "application/json");

  /* check if we want to verify keystone's ssl certs */
  // 按网关配置决定是否校验 Keystone 的 TLS 证书。
  validate.set_verify_ssl(cct->_conf->rgw_keystone_verify_ssl);

  /* create json credentials request body */
  // 构造外层对象和接口要求的嵌套凭据对象。
  JSONFormatter credentials(false);
  credentials.open_object_section("");
  credentials.open_object_section("credentials");
  // 访问键标识要核验的凭据。
  credentials.dump_string("access", sview2cstr(access_key_id).data());
  // 接口的令牌字段承载经过 Base64 编码的待签名串。
  credentials.dump_string("token", rgw::to_base64(string_to_sign));
  // 同时提交客户端给出的签名供远端比对。
  credentials.dump_string("signature", sview2cstr(signature).data());
  credentials.close_section();
  credentials.close_section();

  std::stringstream os;
  // 将完整 JSON 序列化后设置发送正文及其字节长度。
  credentials.flush(os);
  validate.set_post_data(os.str());
  validate.set_send_length(os.str().length());

  /* send request */
  // 等待远端验签返回，先按 HTTP 状态识别协议错误。
  ret = validate.process(dpp, y);

  /* if the supplied signature is wrong, we will get 401 from Keystone */
  // 将 401 映射为签名不匹配，上层据此明确拒绝本次认证。
  if (validate.get_http_status() ==
          decltype(validate)::HTTP_STATUS_UNAUTHORIZED) {
    return std::make_pair(boost::none, -ERR_SIGNATURE_NO_MATCH);
  } else if (validate.get_http_status() ==
          decltype(validate)::HTTP_STATUS_NOTFOUND) {
    // 将 404 解释为访问键无效，允许策略按普通失败处理。
    return std::make_pair(boost::none, -ERR_INVALID_ACCESS_KEY);
  }
  // throw any other http or connection errors
  // 其余负值沿异常路径交给策略，跳过令牌解析。
  if (ret < 0) {
    ldpp_dout(dpp, 2) << "s3 keystone: token validation ERROR: "
                  << token_body_bl.c_str() << dendl;
    throw ret;
  }

  /* now parse response */
  rgw::keystone::TokenEnvelope token_envelope;
  // 此处没有 Swift 主体令牌，用空标识解析 S3 接口返回的身份。
  ret = token_envelope.parse(dpp, std::string(), token_body_bl);
  // 响应不可解析时阻止后续密钥查询。
  if (ret < 0) {
    ldpp_dout(dpp, 2) << "s3 keystone: token parsing failed, ret=0" << ret
                  << dendl;
    throw ret;
  }

  // 将解析出的令牌交给调用者，再由其决定是否填充缓存。
  return std::make_pair(std::move(token_envelope), 0);
}

// 验签成功后按返回的用户 ID 和本次访问键查询配套密钥。
auto EC2Engine::get_secret_from_keystone(const DoutPrefixProvider* dpp,
                                         const std::string& user_id,
                                         const std::string_view& access_key_id,
                                         optional_yield y) const
    -> std::pair<boost::optional<std::string>, int>
{
  /*  Fetch from /users/{USER_ID}/credentials/OS-EC2/{ACCESS_KEY_ID} */
  /* Should return json with response key "credential" which contains entry "secret"*/

  /* prepare keystone url */
  // 从共享配置重新取得密钥查询所需的服务地址。
  std::string keystone_url = config.get_endpoint_url();
  // 此阶段用空密钥和错误码报告端点缺失，保留先前的验签结果。
  if (keystone_url.empty()) {
    return make_pair(boost::none, -EINVAL);
  }

  // 路径同时限定用户与访问键，区分同一用户的多套凭据。
  keystone_url.append("v3/");
  keystone_url.append("users/");
  keystone_url.append(user_id);
  keystone_url.append("/credentials/OS-EC2/");
  keystone_url.append(std::string(access_key_id));

  /* get authentication token for Keystone. */
  std::string admin_token;
  bool admin_token_cached = false;
  // 单独取得密钥查询的管理令牌，不使用客户端签名作为请求头。
  int ret = rgw::keystone::Service::get_admin_token(dpp, token_cache, config,
                                                    y, admin_token, admin_token_cached);
  // 无法取得管理令牌时结束密钥查询并返回原错误。
  if (ret < 0) {
    ldpp_dout(dpp, 2) << "s3 keystone: cannot get token for keystone access"
                  << dendl;
    return make_pair(boost::none, ret);
  }

  using RGWGetAccessSecret
    = rgw::keystone::Service::RGWKeystoneHTTPTransceiver;

  /* The container for plain response obtained from Keystone.*/
  ceph::bufferlist token_body_bl;
  // 用 GET 接收凭据对象，后续只提取其中的密钥。
  RGWGetAccessSecret secret(cct, "GET", keystone_url, &token_body_bl);

  /* set required headers for keystone request */
  // 用网关管理令牌授权读取指定用户的凭据。
  secret.append_header("X-Auth-Token", admin_token);

  /* check if we want to verify keystone's ssl certs */
  // 密钥查询也遵循 Keystone 证书验证配置。
  secret.set_verify_ssl(cct->_conf->rgw_keystone_verify_ssl);

  /* send request */
  // 在读取状态和正文之前等待 HTTP 调用结束。
  ret = secret.process(dpp, y);

  /* if the supplied access key isn't found, we will get 404 from Keystone */
  // 远端找不到该凭据时返回无效访问键。
  if (secret.get_http_status() ==
          decltype(secret)::HTTP_STATUS_NOTFOUND) {
    return make_pair(boost::none, -ERR_INVALID_ACCESS_KEY);
  }
  // return any other http or connection errors
  // 其他调用失败按原码返回，不尝试从错误正文提取密钥。
  if (ret < 0) {
    ldpp_dout(dpp, 2) << "s3 keystone: secret fetching error: "
                  << token_body_bl.c_str() << dendl;
    return make_pair(boost::none, ret);
  }

  /* now parse response */

  try {
    // 先解析响应，再要求凭据字段确实是对象。
    const auto response = ceph_json::parse(token_body_bl);
    const auto& credential = ceph_json::require_object(response, "credential");

    // 密钥必须是字符串，成功时与零错误码一起返回。
    return make_pair(
      ceph_json::require<std::string>(credential, "secret"), 0);
  } catch (const JSONDecoder::err& err) {
    // 缺字段或类型不符等解码错误统一转为参数错误。
    ldpp_dout(dpp, 0) << "Keystone credential parse error: " << err.what() << dendl;
    return make_pair(boost::none, -EINVAL);
  }
}

/*
 * Try to get a token for S3 authentication, using a secret cache if available
 */
// 先尝试本地签名匹配，必要时远端验签并补充可复用的密钥。
auto EC2Engine::get_access_token(const DoutPrefixProvider* dpp,
                                 const std::string_view& access_key_id,
                                 const std::string& string_to_sign,
                                 const std::string_view& signature,
                                 const signature_factory_t& signature_factory,
                                 bool ignore_signature,
                                 optional_yield y) const
    -> access_token_result
{
  using server_signature_t = VersionAbstractor::server_signature_t;
  // 分开保存身份与密钥，因为两次远端请求可以只成功一次。
  boost::optional<rgw::keystone::TokenEnvelope> token;
  boost::optional<std::string> secret;
  int failure_reason;

  /* Get a token from the cache if one has already been stored */
  boost::optional<boost::tuple<rgw::keystone::TokenEnvelope, std::string>>
    // 以访问键 ID 查询成对副本，离开缓存锁后才计算签名。
    t = secret_cache.find(std::string(access_key_id));

  /* Check that credentials can correctly be used to sign data */
  // 只有缓存仍有效时才适用本地快速路径。
  if (t) {
    /* We should ignore checking signature in cache if caller tells us to which
     * means we're handling a HTTP OPTIONS call. */
    // CORS 预检命中时直接使用缓存身份，未命中仍会请求远端。
    if (ignore_signature) {
      ldpp_dout(dpp, 20) << "ignore_signature set and found in cache" << dendl;
      return {t->get<0>(), t->get<1>(), 0};
    } else {
      // 保留客户端签名的完整视图长度以便比较。
      std::string sig(signature);
      // 用当前版本的签名算法、缓存密钥和本次待签名串计算服务端签名。
      server_signature_t server_signature = signature_factory(cct, t->get<1>(), string_to_sign);
      // 两者一致才复用这份身份及密钥。
      if (sig.compare(server_signature) == 0) {
        return {t->get<0>(), t->get<1>(), 0};
      } else {
        // 不一致仅使本次本地尝试失败，此处不删除缓存项。
        ldpp_dout(dpp, 0) << "Secret string does not correctly sign payload, cache miss" << dendl;
      }
    }
  } else {
    ldpp_dout(dpp, 0) << "No stored secret string, cache miss" << dendl;
  }

  /* No cached token, token expired, or secret invalid: fall back to keystone */
  // 本地无法确认时交给远端验签，由其返回最终令牌或错误原因。
  std::tie(token, failure_reason) =
      get_from_keystone(dpp, access_key_id, string_to_sign, signature, y);

  // 只有验签取得身份后才知道应查询哪个用户的密钥。
  if (token) {
    /* Fetch secret from keystone for the access_key_id */
    // 第二次查询会更新错误码，但不会清除第一次取得的令牌。
    std::tie(secret, failure_reason) =
        get_secret_from_keystone(dpp, token->get_user_id(), access_key_id, y);

    // 密钥缺失时跳过缓存填充，后续仍可检查令牌。
    if (secret) {
      /* Add token, secret pair to cache, and set timeout */
      // 在外层检查有效期和角色之前就已写入成对凭据。
      secret_cache.add(std::string(access_key_id), *token, *secret);
    }
  }

  // 同时返回两阶段结果，让认证入口区分无令牌与仅缺密钥。
  return {token, secret, failure_reason};
}

// S3 远端身份使用默认 ACL 查找规则。
EC2Engine::acl_strategy_t
EC2Engine::get_acl_strategy(const EC2Engine::token_envelope_t&) const
{
  /* This is based on the assumption that the default acl strategy in
   * get_perms_from_aclspec, will take care. Extra acl spec is not required. */
  // 空回调表示不追加 Swift 风格的项目和用户匹配项。
  return nullptr;
}

// 把 Keystone 项目、角色及本次 S3 访问键组织成远端身份。
EC2Engine::auth_info_t
EC2Engine::get_creds_info(const EC2Engine::token_envelope_t& token,
                          const std::string& access_key_id
                         ) const noexcept
{
  using acct_privilege_t = \
    rgw::auth::RemoteApplier::AuthInfo::acct_privilege_t;

  /* Check whether the user has an admin status. is_admin is set by
   * update_roles() from the accepted-admin-roles list. */
  // 无管理员角色时保持普通账户等级。
  acct_privilege_t level = acct_privilege_t::IS_PLAIN_ACCT;
  // 逐项检查已分类角色，找到管理员即可确定等级。
  for (const auto& role : token.roles) {
    // 此处只看管理员标志，没有 Swift 分支的系统读取排除条件。
    if (role.is_admin) {
      level = acct_privilege_t::IS_ADMIN_ACCT;
      break;
    }
  }

  /* Role-tier cap: read-only when every granting role is a
   * project_reader, no implicit permissions at all when every granting
   * role is implicit_deny, full control otherwise. */
  // 权限掩码独立取自角色分类结果，准入成功也可能为零。
  const uint32_t perm_mask = token.effective_perm_mask();

  /* Build keystone scope info if ops logging is enabled */
  // 提取按配置启用的作用域信息供操作日志使用。
  auto keystone_scope = rgw::keystone::build_scope_info(cct, token);

  std::vector<std::string> role_names;
  // 重新遍历全部角色，避免只保留首个管理员之前的名称。
  for (const auto& role : token.roles) {
    role_names.push_back(role.name);
  }

  // 项目标识用于映射 RGW 用户，实际 Keystone 用户信息另存。
  return auth_info_t {
    /* Suggested account name for the authenticated user. */
    rgw_user(token.get_project_id()),
    /* User's display name (aka real name). */
    token.get_project_name(),
    /* Keystone doesn't support RGW's subuser concept,perm_mask is FULL_CONTROL for
     * regular users. The project_reader cap above is the sole exception. */
    perm_mask,
    level,
    // 保留发起 S3 请求的访问键，子用户字段保持未指定。
    access_key_id,
    rgw::auth::RemoteApplier::AuthInfo::NO_SUBUSER,
    token.get_user_name(),
    TYPE_KEYSTONE,
    // 移交作用域和完整角色列表，非空用户 ID 还会写入策略环境的 keystone:userid。
    std::move(keystone_scope),
    std::move(role_names),
    token.get_user_id()
  };
}

// 接收基类提取的请求签名材料，按 Keystone 令牌决定身份和完成器。
rgw::auth::Engine::result_t EC2Engine::authenticate(
  const DoutPrefixProvider* dpp,
  const std::string_view& access_key_id,
  const std::string_view& signature,
  const std::string_view& session_token,
  const string_to_sign_t& string_to_sign,
  const signature_factory_t& signature_factory,
  const completer_factory_t& completer_factory,
  const req_state* s,
  optional_yield y) const
{
  /* This will be initialized on the first call to this method. In C++11 it's
   * also thread-safe. */
  // S3 首次认证时建立独立于 Swift 的角色配置快照。
  static const struct RolesCacher {
    // 分别解析模式集合，以便准入后仍能识别权限档位。
    explicit RolesCacher(CephContext* const cct) {
      get_str_vec(cct->_conf->rgw_keystone_accepted_roles, plain);
      get_str_vec(cct->_conf->rgw_keystone_accepted_admin_roles, admin);
      get_str_vec(cct->_conf->rgw_keystone_accepted_reader_roles, system_reader);
      get_str_vec(cct->_conf->rgw_keystone_accepted_project_reader_roles, project_reader);
      get_str_vec(cct->_conf->rgw_keystone_implicit_deny_roles, implicit_deny);

      /* Admit the project-reader and implicit-deny tiers on their own, the
       * same way an admin role is admitted. A user whose only role is one of
       * these is still accepted, and its role flag caps what it may do.
       * system_reader is not merged here: it grants cross-cluster read and
       * also needs an admin role. */
      // 合并可单独准入的角色，保留各自原列表供分类使用。
      plain.insert(std::end(plain), std::begin(admin), std::end(admin));
      plain.insert(std::end(plain), std::begin(project_reader), std::end(project_reader));
      plain.insert(std::end(plain), std::begin(implicit_deny), std::end(implicit_deny));
    }

    // 汇总普通角色及已合并的可接受模式。
    std::vector<std::string> plain;
    // 管理员匹配会影响账户等级和权限档位。
    std::vector<std::string> admin;
    // 系统读取模式单独传入分类函数。
    std::vector<std::string> system_reader;
    // 项目读取角色仅提供读及读 ACL 的档位。
    std::vector<std::string> project_reader;
    // 隐式拒绝角色可以建立零权限档位。
    std::vector<std::string> implicit_deny;
  } accepted_roles(cct);

  /* When we handle a HTTP OPTIONS call we must ignore the signature */
  // 仅跨域预检请求要求本地缓存路径跳过签名比较。
  bool ignore_signature = (s->op_type == RGW_OP_OPTIONS_CORS);

  // 取得令牌、可选密钥和最近一次查询的错误码。
  auto [t, secret_key, failure_reason] =
    get_access_token(dpp, access_key_id, string_to_sign,
                     signature, signature_factory, ignore_signature, y);
  // 仅在没有令牌时按错误码选择失败方式。
  if (! t) {
    // 签名不匹配要求停止当前策略继续尝试其他引擎。
    if (failure_reason == -ERR_SIGNATURE_NO_MATCH) {
      // we looked up a secret but it didn't generate the same signature as
      // the client. since we found this access key in keystone, we should
      // reject the request instead of trying other engines
      return result_t::reject(failure_reason);
    }
    // 其他无令牌结果交给策略按普通失败处理。
    return result_t::deny(failure_reason);
  }

  /* Verify expiration. */
  // 缓存和远端结果都要复查令牌期限，S3 没有服务令牌宽限分支。
  if (t->expired()) {
    ldpp_dout(dpp, 0) << "got expired token: " << t->get_project_name()
                  << ":" << t->get_user_name()
                  << " expired: " << t->get_expires() << dendl;
    return result_t::deny();
  }

  /* Classify roles first, then admit on the result rather than rescanning
   * the config lists. */
  // 在本次令牌副本上重新分类，缓存命中也不能省略。
  t->update_roles(accepted_roles.plain,
                  accepted_roles.admin,
                  accepted_roles.system_reader,
                  accepted_roles.project_reader,
                  accepted_roles.implicit_deny);

  // 未匹配任何允许的角色时不创建身份应用器。
  if (! t->admitted()) {
    ldpp_dout(dpp, 5) << "s3 keystone: user does not hold a matching role;"
                     " required roles: "
                  << cct->_conf->rgw_keystone_accepted_roles << dendl;
    return result_t::deny();
  }

  /* everything seems fine, continue with this user */
  ldpp_dout(dpp, 5) << "s3 keystone: validated token: " << t->get_project_name()
                << ":" << t->get_user_name()
                << " expires: " << t->get_expires() << dendl;

  // 由 S3 工厂封装系统请求支持，身份中保留原访问键。
  auto apl = apl_factory->create_apl_remote(cct, s, get_acl_strategy(*t),
                                            get_creds_info(*t, std::string(access_key_id)));
  // 将可能为空的密钥交给签名版本对应的完成器工厂，具体校验取决于工厂。
  return result_t::grant(std::move(apl), completer_factory(secret_key));
}

// 在同一临界区内检查有效期、复制凭据并调整最近使用顺序。
bool SecretCache::find(const std::string& token_id,
                       SecretCache::token_envelope_t& token,
		       std::string &secret)
{
  // 与写入和淘汰共用互斥锁，所有返回路径都由守卫释放锁。
  std::lock_guard<std::mutex> l(lock);

  // 按访问键定位条目，持锁期间写入方不能替换其链表位置。
  map<std::string, secret_entry>::iterator iter = secrets.find(token_id);
  // 缺失时不修改输出参数。
  if (iter == secrets.end()) {
    return false;
  }

  secret_entry& entry = iter->second;
  // 先摘下旧节点，过期则无需重挂，命中则移到表头。
  secrets_lru.erase(entry.lru_iter);

  // 在锁内读取当前时间，按实际查找时刻判断本地期限。
  const utime_t now = ceph_clock_now();
  // 令牌过期或当前时间严格超过本地截止值，任一成立都淘汰。
  if (entry.token.expired() || now > entry.expires) {
    // 链表节点已移除，同步删除映射项后返回未命中。
    secrets.erase(iter);
    return false;
  }
  // 在解锁前复制同一条目的两个字段，防止读到不同批次的凭据。
  token = entry.token;
  secret = entry.secret;

  // 命中只更新最近使用顺序，不延长本地有效期。
  secrets_lru.push_front(token_id);
  // 用新节点位置替换已失效的迭代器。
  entry.lru_iter = secrets_lru.begin();

  return true;
}

// 在互斥锁保护下更新成对凭据，并按访问顺序限制缓存大小。
void SecretCache::add(const std::string& token_id,
                      const SecretCache::token_envelope_t& token,
		      const std::string& secret)
{
  // 与查找使用同一把互斥锁，直到映射和链表都更新完毕才释放。
  std::lock_guard<std::mutex> l(lock);

  // 查找同名访问键以区分覆盖与首次插入。
  map<string, secret_entry>::iterator iter = secrets.find(token_id);
  // 覆盖前先删除旧节点，防止同一访问键占用多个淘汰位置。
  if (iter != secrets.end()) {
    secret_entry& e = iter->second;
    secrets_lru.erase(e.lru_iter);
  }

  // 以本次填充时刻重新起算本地有效期。
  const utime_t now = ceph_clock_now();
  // 新增和覆盖都把该访问键放到最近使用端。
  secrets_lru.push_front(token_id);
  // 复用已有条目或创建空条目，再一起更新令牌与密钥。
  secret_entry& entry = secrets[token_id];
  entry.token = token;
  entry.secret = secret;
  // 本地期限按配置时长计算，令牌自身的期限由查找时另行检查。
  entry.expires = now + s3_token_expiry_length;
  // 保存表头节点以便下次命中或替换时直接摘除。
  entry.lru_iter = secrets_lru.begin();

  // 超限时持续从尾部淘汰，容量为零时连刚写入的条目也会移除。
  while (secrets_lru.size() > max) {
    // 表尾对应最久未使用的访问键。
    list<string>::reverse_iterator riter = secrets_lru.rbegin();
    // 通过尾部键找到必须同步删除的映射项。
    iter = secrets.find(*riter);
    // 锁内链表节点应始终存在对应的映射记录。
    assert(iter != secrets.end());
    // 先删除凭据，再移除保存该键的尾节点。
    secrets.erase(iter);
    secrets_lru.pop_back();
  }
}

}; /* namespace keystone */
}; /* namespace auth */
}; /* namespace rgw */
