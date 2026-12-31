// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <array>
#include <string>
#include <variant>

#include "common/errno.h"
#include "rgw_common.h"
#include "rgw_auth.h"
#include "rgw_quota.h"
#include "driver/rados/rgw_user.h"
#include "rgw_http_client.h"
#include "rgw_iam_managed_policy.h"
#include "rgw_keystone.h"
#include "rgw_sal.h"
#include "rgw_log.h"

#include "include/function2.hpp"
#include "include/str_list.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw

using namespace std;

namespace rgw {
namespace auth {

// match a principal by path/name[:subuser]
// 按路径、名称和可选子用户逐段消耗策略主体的资源部分。
static bool match_principal(std::string_view path,
                            std::string_view name,
                            std::string_view subuser,
                            std::string_view expected)
{
  // leading / was already matched by ":user/" in parse_principal()
  // 非空路径按约定以斜杠起始，主体资源部分已去掉该分隔符。
  if (!path.empty()) {
    path.remove_prefix(1);
  }

  // match user path
  // 路径不符时不能只凭末尾同名用户匹配。
  if (!expected.starts_with(path)) {
    return false;
  }
  // 越过已核对的路径，后续仅比较名称和子用户。
  expected.remove_prefix(path.size());

  // match user by id
  // 名称必须紧跟路径，不能跳过中间目录。
  if (!expected.starts_with(name)) {
    return false;
  }
  expected.remove_prefix(name.size());
  // 恰好匹配主名就成功，此时不要求凭证没有子用户。
  if (expected.empty()) { // exact match
    return true;
  }

  // try to match name:subuser
  // 名称后有剩余字符时只接受冒号，避免把同前缀用户混为一人。
  if (!expected.starts_with(":")) {
    return false;
  }
  expected.remove_prefix(1);
  // 只有冒号而没有子用户名时拒绝匹配。
  if (expected.empty()) {
    return false;
  }
  // 星号接受任意子用户，否则必须逐字相等。
  return (expected == "*" || expected == subuser);
}

// 对可能加入账号的用户，按资源所有者的键类型分别核对。
static bool match_owner(const rgw_owner& owner, const rgw_user& uid,
                        const std::optional<RGWAccountInfo>& account)
{
  return std::visit(fu2::overload(
      // 用户型键直接比较完整用户标识。
      [&uid] (const rgw_user& u) { return u == uid; },
      [&account] (const rgw_account_id& a) {
        // 账号型键要求已加载账号且标识相同。
        return account && a == account->id;
      }), owner);
}

// 仅持有用户键的调用方不能证明账号所有权。
static bool match_owner(const rgw_owner& owner, const rgw_user& uid)
{
  return std::visit(fu2::overload(
      [&uid] (const rgw_user& u) { return u == uid; },
      [] (const rgw_account_id&) { return false; }), owner);
}

// 仅按账号判断时，即使用户属于该账号也不匹配用户型键。
static bool match_owner(const rgw_owner& owner, const RGWAccountInfo& account)
{
  return std::visit(fu2::overload(
      [] (const rgw_user&) { return false; },
      [&account] (const rgw_account_id& a) {
        return a == account.id;
      }), owner);
}

// 策略主体的账号段可以写账号标识，也可以写租户。
static bool match_account_or_tenant(const std::optional<RGWAccountInfo>& account,
                                    std::string_view tenant,
                                    std::string_view expected)
{
  // 即使存在账号，仍保留对租户写法的匹配。
  return (account && account->id == expected)
      || (tenant == expected);
}

// 将属性内按名称保存的策略正文还原为可求值的身份策略。
static void load_inline_policy(CephContext* cct, const bufferlist& bl,
                               const string* tenant,
                               std::vector<rgw::IAM::Policy>& policies)
{
  map<string, string> policy_map;
  using ceph::decode;
  // 先解码整张名称到策略文本的映射。
  decode(policy_map, bl);
  // 逐篇按传入的租户限制解析，追加到已有策略集合。
  for (const auto& [name, policy] : policy_map) {
    policies.emplace_back(cct, tenant, policy, false);
  }
}

// 托管策略属性只保存引用，需要再按资源名查找定义。
static void load_managed_policy(CephContext* cct, const bufferlist& bl,
                                std::vector<rgw::IAM::Policy>& policies)
{
  rgw::IAM::ManagedPolicies policy_set;
  using ceph::decode;
  // 解码用户或组已附加的托管策略集合。
  decode(policy_set, bl);
  // 遍历所有引用，找不到定义的条目不加入结果。
  for (const auto& arn : policy_set.arns) {
    if (auto p = rgw::IAM::get_managed_policy(cct, arn); p) {
      policies.push_back(std::move(*p));
    }
  }
}

// 读取一个用户组的属性，将两种策略追加到用户的策略集合。
static int load_group_policies(const DoutPrefixProvider* dpp,
                               optional_yield y,
                               rgw::sal::Driver* driver,
                               const std::string* tenant,
                               std::string_view group_id,
                               std::vector<rgw::IAM::Policy>& policies)
{
  RGWGroupInfo info;
  rgw::sal::Attrs attrs;
  RGWObjVersionTracker objv;
  // 按成员关系中保存的组标识查找，沿用认证请求的让出上下文。
  int r = driver->load_group_by_id(dpp, y, group_id, info, attrs, objv);
  // 缺组与其他错误留给遍历成员关系的调用方区分。
  if (r < 0) {
    return r;
  }

  CephContext* cct = dpp->get_cct();
  // 组内联策略从组的 IAM 属性取出，并沿用用户的租户限制。
  if (auto i = attrs.find(RGW_ATTR_IAM_POLICY); i != attrs.end()) {
    load_inline_policy(cct, i->second, tenant, policies);
  }
  // 托管策略与内联策略可同时存在，需要分别读取。
  if (auto i = attrs.find(RGW_ATTR_MANAGED_POLICY); i != attrs.end()) {
    load_managed_policy(cct, i->second, policies);
  }
  return 0;
}

// 先解析用户所属账号，再汇集用户自身和各组授予的策略。
int load_account_and_policies(const DoutPrefixProvider* dpp,
                              optional_yield y,
                              sal::Driver* driver,
                              const RGWUserInfo& info,
                              const sal::Attrs& attrs,
                              std::optional<RGWAccountInfo>& account,
                              std::vector<IAM::Policy>& policies)
{
  // 独立用户跳过账号读取，仍要读取自己的策略。
  if (!info.account_id.empty()) {
    // 先在输出参数中构造记录，调用者应结合返回码判断读取是否成功。
    account.emplace();
    rgw::sal::Attrs attrs; // ignored
    RGWObjVersionTracker objv; // ignored
    // 按用户资料的账号标识加载，账号属性与用户属性分开存放。
    int r = driver->load_account_by_id(dpp, y, info.account_id,
                                       *account, attrs, objv);
    // 账号加载失败立即返回，此时尚未处理用户和组策略。
    if (r < 0) {
      ldpp_dout(dpp, 1) << "ERROR: failed to load account "
          << info.account_id << " for user " << info.user_id
          << ": " << cpp_strerror(r) << dendl;
      return r;
    }
  }

  // non-account identity policy is restricted to the current tenant
  // 仅独立用户传入租户限制，账号用户传空指针。
  const std::string* policy_tenant = info.account_id.empty()
      ? &info.user_id.tenant : nullptr;

  // load user policies from user attrs
  CephContext* cct = dpp->get_cct();
  // 从调用者提供的用户属性读取内联策略正文。
  if (auto bl = attrs.find(RGW_ATTR_USER_POLICY); bl != attrs.end()) {
    load_inline_policy(cct, bl->second, policy_tenant, policies);
  }
  // 继续解析用户直接附加的托管策略引用。
  if (auto bl = attrs.find(RGW_ATTR_MANAGED_POLICY); bl != attrs.end()) {
    load_managed_policy(cct, bl->second, policies);
  }

  // load each group and its policies
  // 逐组追加继承的策略，前面已加入的条目会保留。
  for (const auto& id : info.group_ids) {
    int r = load_group_policies(dpp, y, driver, policy_tenant, id, policies);
    // 多站点同步可能先到用户再到组，暂缺的组跳过并继续。
    if (r == -ENOENT) {
      // in multisite, metadata sync may race to replicate the user before its
      // group. ignore ENOENT here so we don't reject all the user's requests
      // in the meantime
      ldpp_dout(dpp, 1) << "WARNING: skipping nonexistent group id " << id
          << " for user " << info.user_id << ": " << cpp_strerror(r) << dendl;
    // 其他读取错误中断遍历，已经追加的策略不会在此撤销。
    } else if (r < 0) {
      ldpp_dout(dpp, 1) << "ERROR: failed to load group id " << id
          << " for user " << info.user_id << ": " << cpp_strerror(r) << dendl;
      return r;
    }
  }

  return 0;
}

// 将已取得的旧式用户资料包装为操作鉴权可用的身份。
static auto transform_old_authinfo(const RGWUserInfo& user,
                                   std::optional<RGWAccountInfo> account,
                                   std::vector<IAM::Policy> policies,
                                   sal::Driver* driver)
  -> std::unique_ptr<rgw::auth::Identity>
{
  /* This class is not intended for public use. Should be removed altogether
   * with this function after moving all our APIs to the new authentication
   * infrastructure. */
  // 兼容对象只依赖用户资料快照和补载的账号与策略。
  class DummyIdentityApplier : public rgw::auth::IdentityApplier {
    /* For this particular case it's OK to use rgw_user structure to convey
     * the identity info as this was the policy for doing that before the
     * new auth. */
    // 借用驱动以便按旧用户键取得句柄。
    sal::Driver* driver;
    // 保留用户完整标识，用于所有权与授权项匹配。
    const rgw_user id;
    // 账号内的用户主体以显示名匹配。
    const std::string display_name;
    // 主体匹配时还需核对用户路径。
    const std::string path;
    // 合并原资料中的管理员和系统用户标志。
    const bool user_is_admin;
    // 用户类型用于识别账号根身份。
    const uint32_t type;
    // 可选账号决定资源是否按账号归属。
    const std::optional<RGWAccountInfo> account;
    // 缓存补载的策略，供请求修改接口追加。
    const std::vector<IAM::Policy> policies;
  public:
    // 复制必要的用户字段，接管账号和策略以脱离原始用户对象。
    DummyIdentityApplier(const RGWUserInfo& user,
                         std::optional<RGWAccountInfo> account,
                         std::vector<IAM::Policy> policies,
                         sal::Driver* driver)
      : driver(driver),
        id(user.user_id),
        display_name(user.display_name),
        path(user.path),
        user_is_admin(user.admin || user.system),
        type(user.type),
        account(std::move(account)),
        policies(std::move(policies))
    {}

    // 兼容身份为新资源选择账号或用户作为所有者。
    ACLOwner get_aclowner() const {
      ACLOwner owner;
      // 已有账号时标识与显示名都取自账号。
      if (account) {
        owner.id = account->id;
        owner.display_name = account->name;
      } else {
        // 独立用户保留原用户键和显示名。
        owner.id = id;
        owner.display_name = display_name;
      }
      return owner;
    }

    // 此兼容路径仅按用户字符串键查询授权列表。
    uint32_t get_perms_from_aclspec(const DoutPrefixProvider* dpp, const aclspec_t& aclspec) const override {
      return rgw_perms_from_aclspec_default_strategy(id.to_str(), aclspec, dpp);
    }

    // 沿用构造时合并的管理员资格。
    bool is_admin() const override {
      return user_is_admin;
    }

    // 兼容身份同时识别用户和所属账号两种所有者键。
    bool is_owner_of(const rgw_owner& o) const override {
      return match_owner(o, id, account);
    }

    // 有账号时根身份取决于用户类型，独立用户则检查完整权限。
    bool is_root() const override {
      if (account)
        return get_identity_type() == TYPE_ROOT;

      return get_perm_mask() == RGW_PERM_FULL_CONTROL;
    }

    // 以旧用户资料匹配策略主体，此路径没有子用户上下文。
    bool is_identity(const Principal& p) const override {
      // 通配主体无需进一步核对用户信息。
      if (p.is_wildcard()) {
        return true;
      // 账号主体同时兼容租户和账号标识。
      } else if (p.is_account()) {
        return match_account_or_tenant(account, id.tenant,
                                       p.get_account());
      // 用户主体还要核对路径和名称。
      } else if (p.is_user()) {
        std::string_view no_subuser;
        // account users can match both account- and tenant-based arns
        // 账号段命中所属账号时按显示名匹配。
        if (account && p.get_account() == account->id) {
          return match_principal(path, display_name, no_subuser, p.get_id());
        } else {
          // 旧式租户写法使用本地用户标识。
          return p.get_account() == id.tenant
              && match_principal(path, id.id, no_subuser, p.get_id());
        }
      }
      // 角色等其他主体类型不能匹配此兼容用户。
      return false;
    }

    // 旧认证信息没有子用户限制，此接口固定返回完整掩码。
    uint32_t get_perm_mask() const override {
      return RGW_PERM_FULL_CONTROL;
    }

    // 保留原始用户类型用于后续策略判断。
    uint32_t get_identity_type() const override {
      return type;
    }

    // 兼容身份不构造调用者资源名。
    std::optional<rgw::ARN> get_caller_identity() const override {
      return std::nullopt;
    }

    // 此接口不提供旧用户的账号名。
    string get_acct_name() const override {
      return {};
    }

    // 旧认证路径未保留子用户信息。
    string get_subuser() const override {
      return {};
    }
    // 租户来自构造时保存的用户键。
    const std::string& get_tenant() const override {
      return id.tenant;
    }
    // 返回兼容对象持有的账号记录。
    const std::optional<RGWAccountInfo>& get_account() const override {
      return account;
    }

    void write_ops_log_entry(rgw_log_entry& entry) const override {
      if (account) {
        entry.account_id = account->id;
      }
    }

    void to_str(std::ostream& out) const override {
      out << "RGWDummyIdentityApplier(auth_id=" << id
          << ", is_admin=" << user_is_admin << ")";
    }

    // 仅按标识取得用户句柄，这里没有再次读取用户资料。
    auto load_acct_info(const DoutPrefixProvider* dpp) const -> std::unique_ptr<rgw::sal::User> override {
      // noop, this user info was passed in on construction
      return driver->get_user(id);
    }

    // 只有调用此钩子才会将缓存策略追加到请求。
    void modify_request_state(const DoutPrefixProvider* dpp, req_state* s) const {
      // copy our identity policies into req_state
      s->iam_identity_policies.insert(s->iam_identity_policies.end(),
                                      policies.begin(), policies.end());
    }
  };

  // 返回统一身份接口，账号与策略的生命周期随对象延续。
  return std::make_unique<DummyIdentityApplier>(
      user, std::move(account), std::move(policies), driver);
}

// 旧入口没有设置认证身份时，从已有用户句柄补建身份。
auto transform_old_authinfo(const DoutPrefixProvider* dpp,
                            optional_yield y,
                            sal::Driver* driver,
                            sal::User* user,
                            std::vector<IAM::Policy>* policies_)
  -> tl::expected<std::unique_ptr<Identity>, int>
{
  // 直接借用句柄内的资料和属性，不重复读取该用户。
  const RGWUserInfo& info = user->get_info();
  const sal::Attrs& attrs = user->get_attrs();

  std::optional<RGWAccountInfo> account;
  std::vector<IAM::Policy> policies;

  // 补载所属账号及用户和组策略后再构造兼容身份。
  int r = load_account_and_policies(dpp, y, driver, info, attrs,
                                    account, policies);
  // 读取失败时通过预期结果的错误分支交回原错误码。
  if (r < 0) {
    return tl::unexpected(r);
  }

  // 需要独立策略集合的调用者会在移动前得到一份副本。
  if (policies_) { // return policies to caller if requested
    *policies_ = policies;
  }
  // 把剩余资料转给内部构造路径。
  return transform_old_authinfo(info, std::move(account), std::move(policies), driver);
}
} /* namespace auth */
} /* namespace rgw */


// 按完整授权键精确查找，此函数不解释租户别名。
uint32_t rgw_perms_from_aclspec_default_strategy(
  const std::string& uid,
  const rgw::auth::Identity::aclspec_t& aclspec,
  const DoutPrefixProvider *dpp)
{
  ldpp_dout(dpp, 5) << "Searching permissions for uid=" << uid <<  dendl;

  const auto iter = aclspec.find(uid);
  // 命中时返回该项的权限位，调用者可与其他键的结果按位合并。
  if (std::end(aclspec) != iter) {
    ldpp_dout(dpp, 5) << "Found permission: " << iter->second << dendl;
    return iter->second;
  }

  ldpp_dout(dpp, 5) << "Permissions for user not found" << dendl;
  // 未命中贡献零权限，不覆盖其他授权项。
  return 0;
}


// 明确拒绝总会停止遍历，控制标志决定返回哪一次结果。
static inline std::pair<bool, rgw::auth::Engine::result_t>
strategy_handle_rejected(rgw::auth::Engine::result_t&& engine_result,
                         const rgw::auth::Strategy::Control policy,
                         rgw::auth::Engine::result_t&& strategy_result)
{
  using Control = rgw::auth::Strategy::Control;
  switch (policy) {
    // 必要项明确拒绝时直接采用本次原因。
    case Control::REQUISITE:
      /* Don't try next. */
      return std::make_pair(false, std::move(engine_result));

    // 充分项明确拒绝时也不再尝试其他引擎。
    case Control::SUFFICIENT:
      /* Don't try next. */
      return std::make_pair(false, std::move(engine_result));

    // 回退项虽停止遍历，却保留进入本轮前的完整结果。
    case Control::FALLBACK:
      /* Don't try next. */
      return std::make_pair(false, std::move(strategy_result));

    default:
      /* Huh, memory corruption? */
      ceph_abort();
  }
}

// 普通未通过时分别决定能否继续和是否替换累计结果。
static inline std::pair<bool, rgw::auth::Engine::result_t>
strategy_handle_denied(rgw::auth::Engine::result_t&& engine_result,
                       const rgw::auth::Strategy::Control policy,
                       rgw::auth::Engine::result_t&& strategy_result)
{
  using Control = rgw::auth::Strategy::Control;
  switch (policy) {
    // 必要条件未满足，后续引擎不能补救。
    case Control::REQUISITE:
      /* Don't try next. */
      return std::make_pair(false, std::move(engine_result));

    // 充分项未通过时先记住本次失败，再试下一项。
    case Control::SUFFICIENT:
      /* Just try next. */
      return std::make_pair(true, std::move(engine_result));

    // 回退项普通失败既不覆盖旧结果，也不阻止下一项。
    case Control::FALLBACK:
      return std::make_pair(true, std::move(strategy_result));

    default:
      /* Huh, memory corruption? */
      ceph_abort();
  }
}

// 成功时接管本轮身份，只有必要项还需继续检查。
static inline std::pair<bool, rgw::auth::Engine::result_t>
strategy_handle_granted(rgw::auth::Engine::result_t&& engine_result,
                        const rgw::auth::Strategy::Control policy,
                        rgw::auth::Engine::result_t&& strategy_result)
{
  using Control = rgw::auth::Strategy::Control;
  switch (policy) {
    // 必要项通过后暂存结果，后面的引擎仍可改变最终决定。
    case Control::REQUISITE:
      /* Try next. */
      return std::make_pair(true, std::move(engine_result));

    // 充分项通过即可结束当前策略。
    case Control::SUFFICIENT:
      /* Don't try next. */
      return std::make_pair(false, std::move(engine_result));

    // 回退项成功也会替换之前保存的失败结果。
    case Control::FALLBACK:
      /* Don't try next. */
      return std::make_pair(false, std::move(engine_result));

    default:
      /* Huh, memory corruption? */
      ceph_abort();
  }
}

// 按注册顺序尝试引擎，每轮同时更新累计结果和继续标志。
rgw::auth::Engine::result_t
rgw::auth::Strategy::authenticate(const DoutPrefixProvider* dpp, const req_state* const s, optional_yield y) const
{
  // 空栈或只有失败回退项时保留默认的访问拒绝。
  result_t strategy_result = result_t::deny();

  // 每一项都带有独立控制标志，同一引擎可在不同策略中复用。
  for (const stack_item_t& kv : auth_stack) {
    const rgw::auth::Engine& engine = kv.first;
    const auto& policy = kv.second;

    ldpp_dout(dpp, 20) << get_name() << ": trying " << engine.get_name() << dendl;

    result_t engine_result = result_t::deny();
    try {
      // 将只读请求和让出上下文传给本轮引擎。
      engine_result = engine.authenticate(dpp, s, y);
    // 整数异常按普通未通过处理，是否继续仍由控制标志决定。
    } catch (const int err) {
      engine_result = result_t::deny(err);
    }

    bool try_next = true;
    // 必须在移动结果中的身份对象之前判断状态。
    switch (engine_result.get_status()) {
      case result_t::Status::REJECTED: {
        ldpp_dout(dpp, 20) << engine.get_name() << " rejected with reason="
                 << engine_result.get_reason() << dendl;

        // 明确拒绝停止本层遍历，回退项的旧结果仍可能生效。
        std::tie(try_next, strategy_result) = \
          strategy_handle_rejected(std::move(engine_result), policy,
                                   std::move(strategy_result));
        break;
      }
      case result_t::Status::DENIED: {
        ldpp_dout(dpp, 20) << engine.get_name() << " denied with reason="
                 << engine_result.get_reason() << dendl;

        // 普通失败按控制标志选择保留的原因和是否继续。
        std::tie(try_next, strategy_result) = \
          strategy_handle_denied(std::move(engine_result), policy,
                                 std::move(strategy_result));
        break;
      }
      case result_t::Status::GRANTED: {
        ldpp_dout(dpp, 20) << engine.get_name() << " granted access" << dendl;

        // 引擎成功也要检查它是否只是后续认证的必要条件。
        std::tie(try_next, strategy_result) = \
          strategy_handle_granted(std::move(engine_result), policy,
                                  std::move(strategy_result));
        break;
      }
      default: {
        ceph_abort();
      }
    }

    // 一旦本轮要求停止，后面的引擎不会再看到请求。
    if (! try_next) {
      break;
    }
  }

  // 返回最后一次决策所选的结果，可能来自更早的引擎。
  return strategy_result; //NOLINT(bugprone-use-after-move)
}

// 协议入口在此将认证结果写入请求，操作权限由后续阶段判断。
int
rgw::auth::Strategy::apply(const DoutPrefixProvider *dpp, const rgw::auth::Strategy& auth_strategy,
                           req_state* const s, optional_yield y) noexcept
{
  try {
    // 先让整个策略选出结果，避免未选中的引擎改写用户。
    auto result = auth_strategy.authenticate(dpp, s, y);
    // 未通过时直接走错误路径，不取出身份或安装过滤器。
    if (result.get_status() != decltype(result)::Status::GRANTED) {
      /* Access denied is acknowledged by returning a std::unique_ptr with
       * nullptr inside. */
      ldpp_dout(dpp, 5) << "Failed the auth strategy, reason="
                       << result.get_reason() << dendl;
      // Special handling for expired pre-signed URL
      // 过期预签名地址统一返回权限错误，同时保留具体响应说明。
      if (result.get_reason() == -ERR_PRESIGNED_URL_EXPIRED) {
        result = result_t::deny(-EPERM);
        set_req_state_err(s, -EPERM, "The pre-signed URL has expired");
      }
      // Special handling for disabled presigned URL
      // 管理员禁用预签名地址时使用同一错误码和不同说明。
      if (result.get_reason() == -ERR_PRESIGNED_URL_DISABLED) {
        result = result_t::deny(-EPERM);
        set_req_state_err(s, -EPERM, "Presigned URLs are disabled by admin");
      }
      // 将最终错误码交给请求处理层，由其决定如何回包。
      return result.get_reason();
    }

    try {
      // 状态已确认成功，现在才取走唯一身份和可选的校验引用。
      rgw::auth::IdentityApplier::aplptr_t applier = result.get_applier();
      rgw::auth::Completer::cmplptr_t completer = result.get_completer();

      /* Account used by a given RGWOp is decoupled from identity employed
       * in the authorization phase (RGWOp::verify_permissions). */
      // 先取得操作所用用户，远端映射可能在此创建本地记录。
      s->user = applier->load_acct_info(dpp);
      // 把本次凭证的权限限制写入请求，供后续授权使用。
      s->perm_mask = applier->get_perm_mask();

      /* This is the single place where we pass req_state as a pointer
       * to non-const and thus its modification is allowed. In the time
       * of writing only RGWTempURLEngine needed that feature. */
      // 身份加载完成后再注入策略和条件，此时已能取得所属账号。
      applier->modify_request_state(dpp, s);
      // 需要延后校验时先安装输入过滤器，尚未执行最终校验。
      if (completer) {
        completer->modify_request_state(dpp, s);
      }

      // 将身份和校验对象转交请求，供操作鉴权和读取正文后使用。
      s->auth.identity = std::move(applier);
      s->auth.completer = std::move(completer);

      /* Populate the owner info. */
      // 由已安装的身份确定资源所有者，可能与操作用户不同。
      s->owner = s->auth.identity->get_aclowner();

      // 零只表示身份已应用，仍可能在操作授权或正文校验阶段失败。
      return 0;
    // 应用阶段的整数错误直接返回，不回滚此前已写入的请求字段。
    } catch (const int err) {
      ldpp_dout(dpp, 5) << "applier threw err=" << err << dendl;
      return err;
    // 其他标准异常统一按权限错误结束，避免继续使用不完整身份。
    } catch (const std::exception& e) {
      ldpp_dout(dpp, 5) << "applier threw unexpected err: " << e.what()
                        << dendl;
      return -EPERM;
    }
  // 外层保留从认证阶段传出的整数错误。
  } catch (const int err) {
    ldpp_dout(dpp, 5) << "auth engine threw err=" << err << dendl;
    return err;
  // 认证阶段未单独处理的标准异常落入下方权限错误。
  } catch (const std::exception& e) {
    ldpp_dout(dpp, 5) << "auth engine threw unexpected err: " << e.what()
                      << dendl;
  }

  /* We never should be here. */
  return -EPERM;
}

// 按调用顺序追加引擎引用和控制标志，策略不接管引擎所有权。
void
rgw::auth::Strategy::add_engine(const Control ctrl_flag,
                                const Engine& engine) noexcept
{
  auth_stack.push_back(std::make_pair(std::cref(engine), ctrl_flag));
}

// 联合身份创建资源时先看角色是否归属账号。
ACLOwner rgw::auth::WebIdentityApplier::get_aclowner() const
{
  ACLOwner owner;
  // 账号承担资源归属时使用账号标识和名称。
  if (account) {
    owner.id = account->id;
    owner.display_name = account->name;
  } else {
    // 无账号时使用角色租户、令牌主体及专用命名空间组成用户键。
    owner.id = rgw_user{role_tenant, sub, "oidc"};
    owner.display_name = user_name;
  }
  return owner;
}

// 所有权只匹配当前归属方式对应的键类型。
bool rgw::auth::WebIdentityApplier::is_owner_of(const rgw_owner& o) const
{
  // 有账号时不再尝试按联合用户键匹配。
  if (account) {
    return match_owner(o, *account);
  } else {
    return match_owner(o, rgw_user{role_tenant, sub, "oidc"});
  }
}

void rgw::auth::WebIdentityApplier::to_str(std::ostream& out) const
{
  out << "rgw::auth::WebIdentityApplier(sub =" << sub
      << ", user_name=" << user_name
      << ", role_id=" << role_id
      << ", provider_id =" << iss << ")";
}

void rgw::auth::WebIdentityApplier::write_ops_log_entry(rgw_log_entry& entry) const
{
  if (account) {
    entry.account_id = account->id;
  }
  entry.role_id = role_id;
}

// 去掉签发者地址的协议前缀，使其可与提供者主体和条件键比较。
string rgw::auth::WebIdentityApplier::get_idp_url() const
{
  string idp_url = this->iss;
  idp_url = url_remove_prefix(idp_url);
  return idp_url;
}

// 为没有账号且无法映射到已有用户的联合主体创建本地用户。
void rgw::auth::WebIdentityApplier::create_account(const DoutPrefixProvider* dpp,
                                              const rgw_user& acct_user,
                                              const string& display_name,
                                              RGWUserInfo& user_info) const      /* out */
{
  // 按前面选定的命名空间取句柄并填入显示名与联合身份类型。
  std::unique_ptr<rgw::sal::User> user = driver->get_user(acct_user);
  user->get_info().display_name = display_name;
  user->get_info().type = TYPE_WEB;
  // 新用户的桶数上限来自当前网关配置。
  user->get_info().max_buckets =
    cct->_conf.get_val<int64_t>("rgw_user_max_buckets");
  // 分别初始化单桶配额和用户总配额。
  rgw_apply_default_bucket_quota(user->get_info().quota.bucket_quota, cct->_conf);
  rgw_apply_default_user_quota(user->get_info().quota.user_quota, cct->_conf);

  // 不传协程让出上下文，排他写入以免覆盖已有用户。
  int ret = user->store_user(dpp, null_yield, true);
  // 写入失败抛出驱动错误，由身份应用阶段中止请求。
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to store new user info: user="
                  << user << " ret=" << ret << dendl;
    throw ret;
  }
  // 成功后才把新用户资料复制回操作句柄。
  user_info = user->get_info();
}

// 先查联合用户，再兼容旧命名空间和只有桶记录的历史用户。
auto rgw::auth::WebIdentityApplier::load_acct_info(const DoutPrefixProvider* dpp) const -> std::unique_ptr<rgw::sal::User> {
  rgw_user federated_user;
  // 主体标识与角色租户共同定位专用命名空间中的用户。
  federated_user.id = this->sub;
  federated_user.tenant = role_tenant;
  federated_user.ns = "oidc";

  // 先取得操作句柄，是否需要持久化由账号归属决定。
  std::unique_ptr<rgw::sal::User> user = driver->get_user(federated_user);
  // 账号已承担桶归属和统计，只填内存资料即可返回。
  if (account) {
    // we don't need shadow users for account roles because bucket ownership,
    // quota, and stats are tracked by the account instead of the user
    RGWUserInfo& user_info = user->get_info();
    user_info.display_name = user_name;
    user_info.type = TYPE_WEB;
    // the user_info.user_id is initialized by driver->get_user(...)
    return user;
  }

  //Check in oidc namespace
  // 优先加载专用命名空间，任一负返回值都会进入兼容查找。
  if (user->load_user(dpp, null_yield) >= 0) {
    /* Succeeded. */
    // the user_info in user is initialized by user->load_user(...)
    return user;
  }

  // 清除句柄的命名空间后尝试旧式用户键。
  user->clear_ns();
  //Check for old users which wouldn't have been created in oidc namespace
  // 旧用户存在时沿用原资料，无需重新创建。
  if (user->load_user(dpp, null_yield) >= 0) {
    /* Succeeded. */
    // the user_info in user is initialized by user->load_user(...)
    return user;
  }

  //Check if user_id.buckets already exists, may have been from the time, when shadow users didnt exist
  // 两次加载都未成功，改查旧用户键下是否已有桶。
  federated_user.ns = "";
  constexpr bool need_stats = false;
  const std::string marker; // empty
  // 只需一个桶就能确认历史归属，无需桶统计。
  constexpr uint32_t max_items = 1;
  rgw::sal::BucketList buckets;
  // 从空标记开始探查旧命名空间的桶。
  auto ret = driver->list_buckets(dpp, federated_user, federated_user.tenant, marker, marker,
                             max_items, need_stats, buckets, null_yield);
  // 列桶出错时直接返回当前句柄，跳过创建且不抛出该错误。
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: list buckets for the user returned error " << ret << dendl;
    return user;
  }
  // 没有历史桶才在专用命名空间创建用户。
  if (buckets.buckets.empty()) { /* no buckets */
    //In this case user will be created in oidc namespace
    ldpp_dout(dpp, 5) << "NOTICE: incoming user has no buckets " << federated_user << dendl;
    federated_user.ns = "oidc";
  } else {
    //User already has buckets associated, hence wont be created in oidc namespace.
    ldpp_dout(dpp, 5) << "NOTICE: incoming user already has buckets associated " << federated_user << ", won't be created in oidc namespace"<< dendl;
    // 已有桶时沿用空命名空间，让用户键保持一致。
    federated_user.ns = "";
  }

  ldpp_dout(dpp, 0) << "NOTICE: couldn't map oidc federated user " << federated_user << dendl;
  // 使用最终选定的键创建用户，回填前面取得的句柄。
  create_account(dpp, federated_user, this->user_name, user->get_info());
  return user;
}

// 将联合登录响应需要的参数与策略求值需要的条件分别写入请求。
void rgw::auth::WebIdentityApplier::modify_request_state(const DoutPrefixProvider *dpp, req_state* s) const
{
  // 令牌主体透传给后续角色会话操作。
  s->info.args.append("sub", this->sub);
  //this is needed for AssumeRoleWithWebIdentityResponse
  //but if aud is not present in the token, client id can be used
  //from AWS docs - "The intended audience (also known as client ID) of the web identity token."
  //https://docs.aws.amazon.com/STS/latest/APIReference/API_AssumeRoleWithWebIdentity.html
  // 只有受众为空且客户端标识非空时才以客户端标识补足响应参数。
  if (this->aud.empty() && !this->client_id.empty()) {
    s->info.args.append("aud", this->client_id);
  } else {
    s->info.args.append("aud", this->aud);
  }
  // 请求参数保留原始签发者地址和客户端标识。
  s->info.args.append("provider_id", this->iss);
  s->info.args.append("client_id", this->client_id);

  string condition;
  // 策略条件使用去掉协议前缀的提供者地址。
  string idp_url = get_idp_url();
  // 逐条保留原始声明，同名声明可提供多个条件值。
  for (auto& claim : token_claims) {
    // 原始受众声明还需以应用标识条件名再写一份。
    if (claim.first == "aud") {
      condition.clear();
      condition = idp_url + ":app_id";
      s->env.emplace(condition, claim.second);
    }
    condition.clear();
    // 所有声明都写入提供者限定的条件，包括刚处理过的受众。
    condition = idp_url + ":" + claim.first;
    s->env.emplace(condition, claim.second);
  }

  // 有会话主体标签才执行下方的逐项限制。
  if (principal_tags) {
    // 字符串长度按字节计算，键最多一百二十八字节，值最多二百五十六字节。
    constexpr size_t KEY_SIZE = 128, VAL_SIZE = 256;
    std::set<std::pair<string, string>> p_tags = principal_tags.get();
    // 遍历去重后的键值对，不合规的条目单独跳过。
    for (auto& it : p_tags) {
      string key = it.first;
      string val = it.second;
      // 键或值以小写保留前缀开头时忽略该对。
      if (key.find("aws:") == 0 || val.find("aws:") == 0) {
        ldpp_dout(dpp, 0) << "ERROR: Tag/Value can't start with aws:, hence skipping it" << dendl;
        continue;
      }
      // 只有超过上限才跳过，恰好达到上限仍可用。
      if (key.size() > KEY_SIZE || val.size() > VAL_SIZE)  {
        ldpp_dout(dpp, 0) << "ERROR: Invalid tag/value size, hence skipping it" << dendl;
        continue;
      }
      // 主体标签带上条件前缀后保存，供后续会话使用。
      std::string p_key = "aws:PrincipalTag/";
      p_key.append(key);
      s->principal_tags.emplace_back(std::make_pair(p_key, val));
      ldpp_dout(dpp, 10) << "Principal Tag Key: " << p_key << " Value: " << val << dendl;

      // 同一个标签还作为本次请求标签参与策略判断。
      std::string e_key = "aws:RequestTag/";
      e_key.append(key);
      s->env.emplace(e_key, val);
      ldpp_dout(dpp, 10) << "RGW Env Tag Key: " << e_key << " Value: " << val << dendl;

      // 额外保留不带前缀的键名供标签键集合条件使用。
      s->env.emplace("aws:TagKeys", key);
        ldpp_dout(dpp, 10) << "aws:TagKeys: " << key << dendl;

      // 插入后刚好达到五十项才退出此循环，后面的角色标签仍会追加。
      if (s->principal_tags.size() == 50) {
        ldpp_dout(dpp, 0) << "ERROR: Number of tag/value pairs exceeding 50, hence skipping the rest" << dendl;
        break;
      }
    }
  }

  // 角色定义中的标签另行处理，不经过上面的会话标签筛选。
  if (role_tags) {
    // 每个角色标签也会成为会话主体标签。
    for (auto& it : role_tags.get()) {
      std::string p_key = "aws:PrincipalTag/";
      p_key.append(it.first);
      s->principal_tags.emplace_back(std::make_pair(p_key, it.second));
      ldpp_dout(dpp, 10) << "Principal Tag Key: " << p_key << " Value: " << it.second << dendl;

      // 在当前请求环境中以角色资源标签的条件名写入。
      std::string e_key = "iam:ResourceTag/";
      e_key.append(it.first);
      s->env.emplace(e_key, it.second);
      ldpp_dout(dpp, 10) << "RGW Env Tag Key: " << e_key << " Value: " << it.second << dendl;
    }
  }
}

// 联合主体须同时匹配提供者类型、地址及其作用域。
bool rgw::auth::WebIdentityApplier::is_identity(const Principal& p) const
{
  // 即使是通配主体也不满足这里的提供者类型检查。
  if (!p.is_oidc_provider())
    return false;
  // 以规范化的签发者地址核对提供者。
  if (p.get_idp_url() != get_idp_url())
    return false;

  // 全局提供者只接受专用账号段，不回退到角色租户。
  if (is_global_oidc) {
    return p.get_account() == ".global";
  }
  // 非全局提供者优先按所属账号匹配，无账号才使用租户。
  const std::string& acct = account ? account->id : role_tenant;
  return p.get_account() == acct;
}

// 远端身份用空字符串分别表示缺少子用户、密钥或外部用户名。
const std::string rgw::auth::RemoteApplier::AuthInfo::NO_SUBUSER;
const std::string rgw::auth::RemoteApplier::AuthInfo::NO_ACCESS_KEY;
const std::string rgw::auth::RemoteApplier::AuthInfo::NO_KEYSTONE_USER;

/* rgw::auth::RemoteAuthApplier */
// 根据本地映射结果确定新资源的所有者。
ACLOwner rgw::auth::RemoteApplier::get_aclowner() const
{
  ACLOwner owner;
  // 已加载所属账号时使用账号键和账号名。
  if (account) {
    owner.id = account->id;
    owner.display_name = account->name;
  } else {
    // 独立用户采用补全租户后的用户键与远端显示名。
    owner.id = owner_acct_user;
    owner.display_name = info.acct_name;
  }
  return owner;
}

// 合并外部原始用户键、兼容键和后端回调所匹配的权限位。
uint32_t rgw::auth::RemoteApplier::get_perms_from_aclspec(const DoutPrefixProvider* dpp, const aclspec_t& aclspec) const
{
  uint32_t perm = 0;

  /* For backward compatibility with ACLOwner. */
  // 原始键始终参与查找，兼容旧授权记录。
  perm |= rgw_perms_from_aclspec_default_strategy(info.acct_user.to_str(),
                                                  aclspec, dpp);

  /* We also need to cover cases where rgw_keystone_implicit_tenants
   * was enabled. */
  // 远端未指定租户时也检查租户与用户同名的授权键。
  if (info.acct_user.tenant.empty()) {
    const rgw_user tenanted_acct_user(info.acct_user.id, info.acct_user.id);

    // 以按位或保留原始用户键已经取得的权限。
    perm |= rgw_perms_from_aclspec_default_strategy(tenanted_acct_user.to_str(),
                                                    aclspec, dpp);
  }

  /* Now it's a time for invoking additional strategy that was supplied by
   * a specific auth engine. */
  // 后端提供额外匹配规则时，再并入它识别的权限。
  if (extra_acl_strategy) {
    perm |= extra_acl_strategy(aclspec);
  }

  ldpp_dout(dpp, 20) << "from ACL got perm=" << perm << dendl;
  return perm;
}

// 管理员资格直接采用外部引擎给出的级别。
bool rgw::auth::RemoteApplier::is_admin() const
{
  return info.is_admin;
}

// 远端所有权检查只接受用户型键，与生成资源所有者的逻辑不同。
bool rgw::auth::RemoteApplier::is_owner_of(const rgw_owner& o) const
{
  auto* uid = std::get_if<rgw_user>(&o);
  // 即使加载过账号，账号型目标在这里也返回假。
  if (!uid) {
    return false;
  }

  // 原始租户为空时同时认可同名隐式租户。
  if (info.acct_user.tenant.empty()) {
    const rgw_user tenanted_acct_user(info.acct_user.id, info.acct_user.id);

    // 完整的同名租户用户键相等即可认定归属。
    if (tenanted_acct_user == *uid) {
      return true;
    }
  }

  // 兼容键未命中再按外部提供的原始键比较。
  return info.acct_user == *uid;
}

// 远端根身份取决于权限掩码是否恰好等于完整控制。
bool rgw::auth::RemoteApplier::is_root() const
{
  return get_perm_mask() == RGW_PERM_FULL_CONTROL;
}

// 远端主体按认证信息推导租户，不读取映射后的账号名。
bool rgw::auth::RemoteApplier::is_identity(const Principal& p) const {
  // We also need to cover cases where rgw_keystone_implicit_tenants
  // was enabled.
  // 缺少显式租户就用远端用户标识作为主体账号段。
  std::string_view tenant = info.acct_user.tenant.empty() ?
                            info.acct_user.id :
                            info.acct_user.tenant;
  // 通配主体不限制远端用户。
  if (p.is_wildcard()) {
    return true;
  // 账号主体只比较推导出的租户。
  } else if (p.is_account()) {
    return p.get_account() == tenant;
  // 用户主体还要求原始用户标识一致。
  } else if (p.is_user()) {
    return p.get_id() == info.acct_user.id
        && p.get_account() == tenant;
  }
  // 其他主体种类不匹配此远端身份。
  return false;
}

void rgw::auth::RemoteApplier::to_str(std::ostream& out) const
{
  out << "rgw::auth::RemoteApplier(acct_user=" << owner_acct_user
      << ", acct_name=" << info.acct_name
      << ", perm_mask=" << info.perm_mask
      << ", is_admin=" << info.is_admin << ")";
}

// 将隐式租户配置解析为两个协议开关，比较时忽略大小写。
void rgw::auth::ImplicitTenants::recompute_value(const ConfigProxy& c)
{
  // 读取当前配置文本，按完整取值区分组合与单协议模式。
  std::string s = c.get_val<std::string>("rgw_keystone_implicit_tenants");
  int v = 0;
  // 两个协议都启用时将两位同时置位。
  if (boost::iequals(s, "both")
    || boost::iequals(s, "true")
    || boost::iequals(s, "1")) {
    v = IMPLICIT_TENANTS_S3|IMPLICIT_TENANTS_SWIFT;
  // 显式关闭时两位都清零，仍可走兼容查找。
  } else if (boost::iequals(s, "0")
    || boost::iequals(s, "none")
    || boost::iequals(s, "false")) {
    v = 0;
  // 仅启用 S3 时两种协议使用不同的用户键空间。
  } else if (boost::iequals(s, "s3")) {
    v = IMPLICIT_TENANTS_S3;
  // 仅启用 Swift 时由它使用隐式租户键。
  } else if (boost::iequals(s, "swift")) {
    v = IMPLICIT_TENANTS_SWIFT;
  } else {  /* "" (and anything else) */
    // 未识别的配置单独标记，供取值时的断言识别。
    v = IMPLICIT_TENANTS_BAD;
    // assert(0);
  }
  // 解析完成后替换缓存，已有取值副本不随之变化。
  saved = v;
}

// 声明观察者只关心影响隐式租户映射的配置。
std::vector<std::string> rgw::auth::ImplicitTenants::get_tracked_keys()
    const noexcept
{
  return {"rgw_keystone_implicit_tenants"s};
}

// 从变更通知选择需要重新计算的配置项。
void rgw::auth::ImplicitTenants::handle_conf_change(const ConfigProxy& c,
	const std::set <std::string> &changed)
{
  // 仅当订阅键包含在本次变更中才刷新缓存。
  if (changed.count("rgw_keystone_implicit_tenants")) {
    recompute_value(c);
  }
}

// 为尚无本地映射的远端用户建立持久记录。
void rgw::auth::RemoteApplier::create_account(const DoutPrefixProvider* dpp,
                                              const rgw_user& acct_user,
                                              bool implicit_tenant,
                                              RGWUserInfo& user_info) const      /* out */
{
  // 先复制原始键，保留后端已经指定的租户。
  owner_acct_user = acct_user;

  /* An upper layer may enforce creating new accounts within their own
   * tenants. */
  // 仅在租户为空且当前协议开启隐式映射时才补入同名租户。
  if (owner_acct_user.tenant.empty() && implicit_tenant) {
    owner_acct_user.tenant = owner_acct_user.id;
  }

  // 用最终所属用户键取得待写句柄，并沿用远端显示名。
  std::unique_ptr<rgw::sal::User> user = driver->get_user(owner_acct_user);
  user->get_info().display_name = info.acct_name;
  // 后端没有给出具体类型时保留句柄的默认类型。
  if (info.acct_type) {
    //ldap/keystone for s3 users
    user->get_info().type = info.acct_type;
  }
  // 读取新用户的桶数量限制。
  user->get_info().max_buckets =
    cct->_conf.get_val<int64_t>("rgw_user_max_buckets");
  // 桶配额和用户配额各取对应配置的默认值。
  rgw_apply_default_bucket_quota(user->get_info().quota.bucket_quota, cct->_conf);
  rgw_apply_default_user_quota(user->get_info().quota.user_quota, cct->_conf);
  // 先把待写资料复制给调用者，写入失败仍会抛出错误。
  user_info = user->get_info();

  // 排他保存新用户，不覆盖并发创建的同键记录。
  int ret = user->store_user(dpp, null_yield, true);
  // 存储失败直接抛出，本层没有重新加载或重试。
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to store new user info: user="
                  << user << " ret=" << ret << dendl;
    throw ret;
  }
}

void rgw::auth::RemoteApplier::write_ops_log_entry(rgw_log_entry& entry) const
{
  entry.access_key_id = info.access_key_id;
  entry.subuser = info.subuser;
  if (account) {
    entry.account_id = account->id;
  }
  entry.user = info.keystone_user;

  if (info.keystone_scope.has_value()) {
    entry.keystone_scope = info.keystone_scope;
  }
}

/* TODO(rzarzynski): we need to handle display_name changes. */
// 按协议选择允许使用的用户键，查找失败后才尝试创建。
auto rgw::auth::RemoteApplier::load_acct_info(const DoutPrefixProvider* dpp) const -> std::unique_ptr<rgw::sal::User>     /* out */
{
  /* It's supposed that RGWRemoteAuthApplier tries to load account info
   * that belongs to the authenticated identity. Another policy may be
   * applied by using a RGWThirdPartyAccountAuthApplier decorator. */
  const rgw_user& acct_user = info.acct_user;
  // 从同一份配置副本判断当前协议是否启用以及是否处于分离模式。
  auto implicit_value = implicit_tenant_context.get_value();
  bool implicit_tenant = implicit_value.implicit_tenants_for_(implicit_tenant_bit);
  bool split_mode = implicit_value.is_split_mode();
  std::unique_ptr<rgw::sal::User> user;

  /* Normally, empty "tenant" field of acct_user means the authenticated
   * identity has the legacy, global tenant. However, due to inclusion
   * of multi-tenancy, we got some special compatibility kludge for remote
   * backends like Keystone.
   * If the global tenant is the requested one, we try the same tenant as
   * the user name first. If that RGWUserInfo exists, we use it. This way,
   * migrated OpenStack users can get their namespaced containers and nobody's
   * the wiser.
   * If that fails, we look up in the requested (possibly empty) tenant.
   * If that fails too, we create the account within the global or separated
   * namespace depending on rgw_keystone_implicit_tenants.
   * For compatibility with previous versions of ceph, it is possible
   * to enable implicit_tenants for only s3 or only swift.
   * in this mode ("split_mode"), we must constrain the id lookups to
   * only use the identifier space that would be used if the id were
   * to be created. */

  // 分离模式下未启用的协议跳过隐式键，避免取用另一协议的用户。
  if (split_mode && !implicit_tenant)
	;	/* suppress lookup for id used by "other" protocol */
  // 原始租户为空且允许兼容查找时，先试租户与用户同名的键。
  else if (acct_user.tenant.empty()) {
    rgw_user tenanted_uid(acct_user.id, acct_user.id);
    // 先按推导键取得句柄，再读取实际用户资料。
    user = driver->get_user(tenanted_uid);

    // 此处只区分成功与负值，失败后仍可能走原始键或创建路径。
    if (user->load_user(dpp, null_yield) >= 0) {
      /* Succeeded. */
      // 补载账号和策略的返回码被忽略，已读到的用户仍会返回。
      (void) load_account_and_policies(dpp, null_yield, driver, user->get_info(),
                                       user->get_attrs(), account, policies);

      // 保留实际命中的隐式键，供后续所有者和租户查询使用。
      owner_acct_user = std::move(tenanted_uid);
      // the user_info in user is initialized by user->load_user(...)
      return user;
    }
  }

  // 为原始用户键准备句柄，即使跳过读取也可接收创建结果。
  user = driver->get_user(acct_user);

  // 分离模式下启用隐式租户的协议跳过原始键查找。
  if (split_mode && implicit_tenant)
	;	/* suppress lookup for id used by "other" protocol */
  // 允许查找原始键且读取成功时复用已有用户。
  else if (user->load_user(dpp, null_yield) >= 0) {
    /* Succeeded. */
    // 这里同样忽略补载错误，策略集合可能只填充了一部分。
    (void) load_account_and_policies(dpp, null_yield, driver, user->get_info(),
                                     user->get_attrs(), account, policies);

    // 原始键命中时无需补写隐式租户。
    owner_acct_user = acct_user;
    // the user_info in user is initialized by user->load_user(...)
    return user;
  }

  ldpp_dout(dpp, 0) << "NOTICE: couldn't map swift user " << acct_user << dendl;
  // 可用查找路径均未成功，按当前协议的开关决定创建位置。
  create_account(dpp, acct_user, implicit_tenant, user->get_info());

  /* Succeeded if we are here (create_account() hasn't thrown). */
  return user;
}

// 把远端用户及本地映射取得的策略条件放入请求。
void rgw::auth::RemoteApplier::modify_request_state(const DoutPrefixProvider* dpp, req_state* s) const
{
  // 用户条件使用外部标识本身，不拼入隐式租户。
  string key = "aws:userid";
  string value = info.acct_user.id;
  s->env.emplace(key, value);

  // copy our identity policies into req_state
  // 追加映射阶段取得的策略，保留请求已有条目。
  s->iam_identity_policies.insert(s->iam_identity_policies.end(),
                                  policies.begin(), policies.end());

  // 按值遍历每个外部角色，避免改动原始名称。
  for (auto role : this->info.keystone_roles) {
    // Keystone roles are case-insensitive. Normalize the roles to
    // lowercase before placing them into the environment.
    // 将角色名转为小写后逐项加入同一个条件键。
    std::transform(role.begin(), role.end(), role.begin(),
      [](unsigned char c){ return std::tolower(c); });
    s->env.emplace("keystone:role", std::move(role));
  }

  // 仅当外部用户标识存在时才提供独立的 Keystone 用户条件。
  if (!info.keystone_user_id.empty()) {
    s->env.emplace("keystone:userid", info.keystone_user_id);
  }
}

// 从实际命中的用户键生成调用者资源名，包含映射后的租户。
std::optional<rgw::ARN> rgw::auth::RemoteApplier::get_caller_identity() const 
{
  return rgw::ARN(owner_acct_user.id, "user", owner_acct_user.tenant, true);
}

/* rgw::auth::LocalApplier */
/* static declaration */
// 本地匿名等路径使用空串表示没有子用户或访问密钥。
const std::string rgw::auth::LocalApplier::NO_SUBUSER;
const std::string rgw::auth::LocalApplier::NO_ACCESS_KEY;

// 本地资源的归属与操作所用的用户句柄可以不同。
ACLOwner rgw::auth::LocalApplier::get_aclowner() const
{
  ACLOwner owner;
  // 已加入账号时让新资源归属于整个账号。
  if (account) {
    owner.id = account->id;
    owner.display_name = account->name;
  } else {
    // 独立用户沿用个人标识和显示名。
    owner.id = user_info.user_id;
    owner.display_name = user_info.display_name;
  }
  return owner;
}

// 本地用户同时保留个人授权和所属账号授权。
uint32_t rgw::auth::LocalApplier::get_perms_from_aclspec(const DoutPrefixProvider* dpp, const aclspec_t& aclspec) const
{
  // match acl grants to the specific user id
  // 先查原用户键，保留加入账号前已有的授权。
  uint32_t mask = rgw_perms_from_aclspec_default_strategy(
      user_info.user_id.to_str(), aclspec, dpp);

  // 只有加载了所属账号才查询账号授权。
  if (account) {
    // account users also match acl grants to the account id. in aws, grantees
    // ONLY refer to accounts. but we continue to match user grants to preserve
    // access when moving legacy users into new accounts
    // 按位合并两种来源，不丢掉任一方独有的权限。
    mask |= rgw_perms_from_aclspec_default_strategy(account->id, aclspec, dpp);
  }

  return mask;
}

// 管理员标志和系统用户标志任一成立即可。
bool rgw::auth::LocalApplier::is_admin() const
{
  return user_info.admin || user_info.system;
}

// 按目标键类型分别核对本地用户或其所属账号。
bool rgw::auth::LocalApplier::is_owner_of(const rgw_owner& o) const
{
  return match_owner(o, user_info.user_id, account);
}

// 账号用户的根身份与独立用户的完整控制权限分别判定。
bool rgw::auth::LocalApplier::is_root() const
{
  // 账号成员即使拥有完整控制掩码也仍需根用户类型。
  if (account)
    return get_identity_type() == TYPE_ROOT;

  // 独立用户依据当前凭证实际生效的权限掩码判断。
  return get_perm_mask() == RGW_PERM_FULL_CONTROL;
}

// 按策略主体类别选择账号、租户和用户名称的匹配规则。
bool rgw::auth::LocalApplier::is_identity(const Principal& p) const {
  // 通配主体直接接受当前身份。
  if (p.is_wildcard()) {
    return true;
  // 账号段既可匹配所属账号标识，也可匹配本地租户。
  } else if (p.is_account()) {
    return match_account_or_tenant(account, user_info.user_id.tenant,
                                   p.get_account());
  // 用户主体还要区分账号内名称和传统租户用户键。
  } else if (p.is_user()) {
    // account users can match both account- and tenant-based arns
    // 账号段命中账号标识时使用显示名，并核对子用户后缀。
    if (account && p.get_account() == account->id) {
      return match_principal(user_info.path, user_info.display_name,
                             subuser, p.get_id());
    } else {
      // 否则先检查租户，再按本地用户标识匹配路径与子用户。
      return p.get_account() == user_info.user_id.tenant
          && match_principal(user_info.path, user_info.user_id.id,
                             subuser, p.get_id());
    }
  }
  // 本地用户不能作为角色等其他主体匹配。
  return false;
}

void rgw::auth::LocalApplier::to_str(std::ostream& out) const {
  out << "rgw::auth::LocalApplier(acct_user=" << user_info.user_id
      << ", acct_name=" << user_info.display_name
      << ", subuser=" << subuser
      << ", perm_mask=" << get_perm_mask()
      << ", is_admin=" << static_cast<bool>(user_info.admin) << ")";
}

// 没有显式权限覆盖值时，按子用户资料推导本次权限。
uint32_t rgw::auth::LocalApplier::get_perm_mask(const std::string& subuser_name,
                                                const RGWUserInfo &uinfo) const
{
  // 只有凭证明确绑定了子用户才查询子用户表。
  if (! subuser_name.empty() && subuser_name != NO_SUBUSER) {
    const auto iter = uinfo.subusers.find(subuser_name);

    // 已知子用户沿用其配置的权限位。
    if (iter != std::end(uinfo.subusers)) {
      return iter->second.perm_mask;
    } else {
      /* Subuser specified but not found. */
      // 找不到指定子用户时不给任何权限，不能退回主用户权限。
      return RGW_PERM_NONE;
    }
  } else {
    /* Due to backward compatibility. */
    // 没有指定子用户时使用完整控制掩码，操作仍需单独鉴权。
    return RGW_PERM_FULL_CONTROL;
  }
}

// 将引擎已加载的用户句柄一次性移交请求。
auto rgw::auth::LocalApplier::load_acct_info(const DoutPrefixProvider* dpp) const -> std::unique_ptr<rgw::sal::User> /* out */
{
  /* Load the account that belongs to the authenticated identity. An extra call
   * to RADOS may be safely skipped in this case. */
  // 释放原指针的所有权后由返回值接管，再次调用将得到空指针。
  return std::unique_ptr<rgw::sal::User>(user.release());
}

// 写入本地凭证对应的用户条件及身份策略。
void rgw::auth::LocalApplier::modify_request_state(const DoutPrefixProvider* dpp, req_state* s) const
{
  string key = "aws:userid";
  // 根用户以账号标识作为条件值，其他用户取个人标识。
  string value = user_info.type == TYPE_ROOT ? user_info.account_id : user_info.user_id.id;
  s->env.emplace(key, value);

  // copy our identity policies into req_state
  // 将本地用户及所属组的策略追加到已有请求策略之后。
  s->iam_identity_policies.insert(s->iam_identity_policies.end(),
                                  policies.begin(), policies.end());
}

void rgw::auth::LocalApplier::write_ops_log_entry(rgw_log_entry& entry) const
{
  entry.access_key_id = access_key_id;
  entry.subuser = subuser;
  if (account) {
    entry.account_id = account->id;
  }
}

// 先复制用户资料再接管句柄，确保移交后仍能进行身份判断。
rgw::auth::LocalApplier::LocalApplier(CephContext* const cct,
                                      std::unique_ptr<rgw::sal::User> user,
                                      std::optional<RGWAccountInfo> account,
                                      std::vector<IAM::Policy> policies,
                                      std::string subuser,
                                      const std::optional<uint32_t>& perm_mask,
                                      const std::string access_key_id)
  : user_info(user->get_info()),
    user(std::move(user)),
    account(std::move(account)),
    policies(std::move(policies)),
    subuser(std::move(subuser)),
    // 未提供权限掩码时存入哨兵值，后续再按子用户推导。
    perm_mask(perm_mask.value_or(RGW_PERM_INVALID)),
    access_key_id(access_key_id) {
}

// 角色创建的资源优先归属角色所在账号。
ACLOwner rgw::auth::RoleApplier::get_aclowner() const
{
  ACLOwner owner;
  // 有账号时不采用会话发起用户作为资源所有者。
  if (role.account) {
    owner.id = role.account->id;
    owner.display_name = role.account->name;
  } else {
    // 无账号时使用令牌中的用户键，显示名取角色名。
    owner.id = token_attrs.user_id;
    owner.display_name = role.name;
  }
  return owner;
}

// 依照生成资源所有者时的同一分支检查归属。
bool rgw::auth::RoleApplier::is_owner_of(const rgw_owner& o) const
{
  // 账号角色仅匹配账号型所有者。
  if (role.account) {
    return match_owner(o, *role.account);
  } else {
    // 独立角色仅匹配令牌用户。
    return match_owner(o, token_attrs.user_id);
  }
}

void rgw::auth::RoleApplier::to_str(std::ostream& out) const {
  out << "rgw::auth::RoleApplier(role name =" << role.name;
  for (auto& policy: role.inline_policies) {
    out << ", role policy =" << policy;
  }
  for (std::string_view arn : role.managed_policies) {
    if (auto p = arn.find('/'); p != arn.npos) {
      out << ", managed policy =" << arn.substr(p + 1);
    } else {
      out << ", managed policy =" << arn;
    }
  }
  out << ", token policy =" << token_attrs.token_policy;
  out << ")";
}

// 角色本身与扮演该角色的具体会话采用不同主体格式。
bool rgw::auth::RoleApplier::is_identity(const Principal& p) const {
  // 通配主体不限制本次角色会话。
  if (p.is_wildcard()) {
    return true;
  // 账号主体允许账号标识或角色租户。
  } else if (p.is_account()) {
    return match_account_or_tenant(role.account, role.tenant,
                                   p.get_account());
  // 匹配角色定义时不传子用户名。
  } else if (p.is_role()) {
    std::string_view no_subuser;
    // account roles can match both account- and tenant-based arns
    // 同时核对归属范围以及带路径的角色名。
    return match_account_or_tenant(role.account, role.tenant, p.get_account())
        && match_principal(role.path, role.name, no_subuser, p.get_id());
  // 会话主体使用角色名和会话名拼成的两段字符串。
  } else if (p.is_assumed_role()) {
    string role_session = role.name + "/" + token_attrs.role_session_name; //role/role-session
    // 这里直接比较角色租户，没有复用账号标识的兼容判断。
    return p.get_account() == role.tenant
        && p.get_role_session() == role_session;
  // 仅无所属账号的角色继续尝试按联合用户标识匹配。
  } else if (!role.account) {
    // non-account roles can match the assuming user principal
    string oidc_id;
    // 令牌用户无命名空间时只取用户标识。
    if (token_attrs.user_id.ns.empty()) {
      oidc_id = token_attrs.user_id.id;
    } else {
      // 有命名空间时以美元符号连接它和用户标识。
      oidc_id = token_attrs.user_id.ns + "$" + token_attrs.user_id.id;
    }
    // 联合用户的账号段取自令牌用户的租户。
    return p.get_id() == oidc_id
        && p.get_account() == token_attrs.user_id.tenant;
  }
  // 不符合上述主体形式时拒绝匹配。
  return false;
}

// 角色操作按令牌用户键获取句柄，不在此读取持久化资料。
auto rgw::auth::RoleApplier::load_acct_info(const DoutPrefixProvider* dpp) const -> std::unique_ptr<rgw::sal::User> /* out */
{
  /* Load the user id */
  std::unique_ptr<rgw::sal::User> user = driver->get_user(this->token_attrs.user_id);
  return user;
}

void rgw::auth::RoleApplier::write_ops_log_entry(rgw_log_entry& entry) const
{
  if (role.account) {
    entry.account_id = role.account->id;
  }
  entry.role_id = role.id;
}

// 分开加载角色身份策略和令牌会话策略，再设置请求条件。
void rgw::auth::RoleApplier::modify_request_state(const DoutPrefixProvider *dpp, req_state* s) const
{
  // non-account identity policy is restricted to the current tenant
  // 无所属账号的角色才把策略限定在当前租户。
  const std::string* policy_tenant = role.account ? nullptr : &role.tenant;

  // 逐篇解析角色自带的内联策略。
  for (const auto& policy : role.inline_policies) {
    try {
      // 成功解析的策略追加到身份策略集合。
      const rgw::IAM::Policy p(s->cct, policy_tenant, policy, false);
      s->iam_identity_policies.push_back(std::move(p));
    // 单篇内联策略解析异常只记日志，仍会继续下一篇。
    } catch (rgw::IAM::PolicyParseException& e) {
      //Control shouldn't reach here as the policy has already been
      //verified earlier
      ldpp_dout(dpp, 20) << "failed to parse role policy: " << e.what() << dendl;
    }
  }
  // 托管策略按资源名逐项查找定义。
  for (const auto& arn : role.managed_policies) {
    try {
      // 只有找到定义才加入身份策略，缺失引用直接略过。
      if (auto p = rgw::IAM::get_managed_policy(s->cct, arn); p) {
        s->iam_identity_policies.push_back(std::move(*p));
      }
    // 托管策略解析失败也不终止整个身份应用过程。
    } catch (rgw::IAM::PolicyParseException& e) {
      //Control shouldn't reach here as the policy has already been
      //verified earlier
      ldpp_dout(dpp, 20) << "failed to parse role policy: " << e.what() << dendl;
    }
  }

  // 令牌可不带额外会话策略，此时跳过解析。
  if (!this->token_attrs.token_policy.empty()) {
    try {
      string policy = this->token_attrs.token_policy;
      // 按同一租户范围解析，但将结果放入单独的会话策略集合。
      const rgw::IAM::Policy p(s->cct, policy_tenant, policy, false);
      s->session_policies.push_back(std::move(p));
    // 会话策略解析异常在此被捕获，后续条件仍会写入。
    } catch (rgw::IAM::PolicyParseException& e) {
      //Control shouldn't reach here as the policy has already been
      //verified earlier
      ldpp_dout(dpp, 20) << "failed to parse token policy: " << e.what() << dendl;
    }
  }

  // 角色标识和会话名以冒号连接，作为会话的用户条件。
  string condition = "aws:userid";
  string value = role.id + ":" + token_attrs.role_session_name;
  s->env.emplace(condition, value);

  // 令牌签发时间直接写入条件环境。
  s->env.emplace("aws:TokenIssueTime", token_attrs.token_issued_at);

  // 逐个还原令牌携带的主体标签条件。
  for (auto& m : token_attrs.principal_tags) {
    s->env.emplace(m.first, m.second);
    ldpp_dout(dpp, 10) << "Principal Tag Key: " << m.first << " Value: " << m.second << dendl;
    // 从带前缀的条件键中取出标签名，另加入标签键集合。
    std::size_t pos = m.first.find('/');
    string key = m.first.substr(pos + 1);
    s->env.emplace("aws:TagKeys", key);
    ldpp_dout(dpp, 10) << "aws:TagKeys: " << key << dendl;
  }

  // 先记录临时凭证来源、租户内角色名和会话名。
  s->token_claims.emplace_back("sts");
  s->token_claims.emplace_back("role_name:" + role.tenant + "$" + role.name);
  s->token_claims.emplace_back("role_session:" + token_attrs.role_session_name);
  // 再按原顺序附加令牌本身携带的声明。
  for (auto& it : token_attrs.token_claims) {
    s->token_claims.emplace_back(it);
  }
}

// 由协议判断匿名方式能否适用，再生成本地匿名身份。
rgw::auth::Engine::result_t
rgw::auth::AnonymousEngine::authenticate(const DoutPrefixProvider* dpp, const req_state* const s, optional_yield y) const
{
  // 不适用时返回普通失败，是否尝试其他方式由策略决定。
  if (! is_applicable(s)) {
    return result_t::deny(-EPERM);
  } else {
    RGWUserInfo user_info;
    // 取得标准匿名用户资料，避免继承原请求用户的身份字段。
    rgw_get_anon_user(user_info);
    // 在克隆句柄上替换资料，策略选中前不覆盖请求用户。
    std::unique_ptr<rgw::sal::User> user = s->user->clone();
    user->get_info() = user_info;
    // 匿名身份不传账号、策略、子用户或密钥，也不启用代入身份。
    auto apl = \
      apl_factory->create_apl_local(cct, s, std::move(user), std::nullopt, {},
                                    rgw::auth::LocalApplier::NO_SUBUSER,
                                    std::nullopt, rgw::auth::LocalApplier::NO_ACCESS_KEY,
                                    false /* is_impersonating */);
    // 此处只确认匿名身份，目标资源能否访问仍由操作鉴权决定。
    return result_t::grant(std::move(apl));
  }
}

namespace rgw::auth {
ACLOwner
PrincipalIdentity::get_aclowner() const
{
  ceph_abort();
  return {};
}

uint32_t
PrincipalIdentity::get_perms_from_aclspec(
    const DoutPrefixProvider* dpp,
    const aclspec_t& aclspec) const
{
  ceph_abort();
  return 0;
}

bool
PrincipalIdentity::is_admin() const
{
  ceph_abort();
  return false;
}

bool
PrincipalIdentity::is_owner_of(const rgw_owner& owner) const
{
  ceph_abort();
  return false;
}

bool
PrincipalIdentity::is_root() const
{
  ceph_abort();
  return false;
}

uint32_t
PrincipalIdentity::get_perm_mask() const
{
  ceph_abort();
  return 0;
}

std::string
PrincipalIdentity::get_acct_name() const
{
  ceph_abort();
  return {};
}

std::string
PrincipalIdentity::get_subuser() const
{
  ceph_abort();
  return {};
}

const std::string&
PrincipalIdentity::get_tenant() const
{
  ceph_abort();
  static std::string empty;
  return empty;
}

const std::optional<RGWAccountInfo>&
PrincipalIdentity::get_account() const
{
  ceph_abort();
  static std::optional<RGWAccountInfo> empty;
  return empty;
}

void
PrincipalIdentity::to_str(std::ostream& out) const
{
  out << id;
}

bool
PrincipalIdentity::is_identity(const Principal& p) const
{
  // Wildcard on either side always matches.
  if (p.is_wildcard() || id.is_wildcard()) {
    return true;
  } else if (p.is_account()) {
    // Compare account to account, since we're matching principal to principal
    return (id.get_account() == p.get_account());
  } else if (p.is_user() || p.is_role()) {
    // Parse out id/path/subuser to pass to match_principal
    std::string_view name;
    std::string path; // We need actual storage to prepend a `/`.
    std::string_view subuser;
    std::string_view res{id.get_id()};
    if (id.is_user() || id.is_role()) {
      auto pos = res.rfind('/');
      if (pos != res.npos) {
        path.push_back('/');
        path.append(res, 0, pos + 1);
        res = res.substr(pos + 1);
      }
    }
    if (p.is_user()) {
      if (!id.is_user()) {
        return false;
      }
      auto pos = res.find(':');
      if (pos != res.npos) {
        subuser = res.substr(pos + 1, res.npos);
        res = res.substr(0, pos);
      }
      name = res;
    } else if (p.is_role()) {
      if (!(id.is_role() || id.is_assumed_role())) {
        return false;
      }
      if (id.is_assumed_role()) {
        auto pos = res.rfind('/');
        name = res.substr(0, pos);
      } else {
        name = res;
      }
    }
    return ((id.get_account() == p.get_account()) &&
            match_principal(path, name, subuser, p.get_id()));
  } else if (p.is_assumed_role()) {
    // Match role/session to role/session
    auto role_session = id.get_role_session();
    if (auto pos = role_session.rfind('/');
        (pos != role_session.npos) && (pos != 0)) {
      if (pos = role_session.rfind('/', pos - 1); pos != role_session.npos) {
        role_session = role_session.substr(pos + 1);
      }
    }
    return (id.is_assumed_role() && (id.get_account() == p.get_account()) &&
            (role_session == p.get_role_session()));
  } else if (p.is_oidc_provider()) {
    return id.is_oidc_provider() && id.get_idp_url() == p.get_idp_url();
  } else if (p.is_service()) {
    return id.is_service() && id.get_service() == p.get_service();
  }
  return false;
}

uint32_t
PrincipalIdentity::get_identity_type() const
{
  if (id.is_role() || id.is_assumed_role()) {
    return TYPE_ROLE;
  } else if (id.is_oidc_provider()) {
    return TYPE_WEB;
  } else {
    return TYPE_RGW;
  }
}

std::optional<rgw::ARN>
PrincipalIdentity::get_caller_identity() const
{
  return std::nullopt;
}
} // namespace rgw::auth
