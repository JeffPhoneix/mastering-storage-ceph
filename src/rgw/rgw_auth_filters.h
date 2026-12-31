// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <optional>
#include <type_traits>

#include <boost/logic/tribool.hpp>

#include "rgw_common.h"
#include "rgw_auth.h"
#include "driver/rados/rgw_user.h"

namespace rgw {
namespace auth {

/* Abstract decorator over any implementation of rgw::auth::IdentityApplier
 * which could be provided both as a pointer-to-object or the object itself. */
// 装饰器只改写特定请求行为，其余身份判断沿内层实现传递。
template <typename DecorateeT>
class DecoratedApplier : public rgw::auth::IdentityApplier {
  // 去掉裸指针后检查实际类型，两种存储方式共用同一接口。
  typedef typename std::remove_pointer<DecorateeT>::type DerefedDecorateeT;

  // 在实例化时排除不能应用到请求的身份类型。
  static_assert(std::is_base_of<rgw::auth::IdentityApplier,
                                DerefedDecorateeT>::value,
                "DecorateeT must be a subclass of rgw::auth::IdentityApplier");

  // 按值保存对象或借用裸指针，指针所指对象须在转发期间有效。
  DecorateeT decoratee;

  /* There is an indirection layer over accessing decoratee to share the same
   * code base between dynamic and static decorators. The difference is about
   * what we store internally: pointer to a decorated object versus the whole
   * object itself. Googling for "SFINAE" can help to understand the code. */
  // 指针版本解引用后允许内层修改自身。
  template <typename T = void,
            typename std::enable_if<
    std::is_pointer<DecorateeT>::value, T>::type* = nullptr>
  DerefedDecorateeT& get_decoratee() {
    return *decoratee;
  }

  // 对象版本直接引用成员，避免每次转发都复制身份。
  template <typename T = void,
            typename std::enable_if<
    ! std::is_pointer<DecorateeT>::value, T>::type* = nullptr>
  DerefedDecorateeT& get_decoratee() {
    return decoratee;
  }

  // 只读查询即使经裸指针访问也只暴露常量引用。
  template <typename T = void,
            typename std::enable_if<
    std::is_pointer<DecorateeT>::value, T>::type* = nullptr>
  const DerefedDecorateeT& get_decoratee() const {
    return *decoratee;
  }

  // 按值持有时从当前装饰器借出只读成员。
  template <typename T = void,
            typename std::enable_if<
    ! std::is_pointer<DecorateeT>::value, T>::type* = nullptr>
  const DerefedDecorateeT& get_decoratee() const {
    return decoratee;
  }

public:
  // 将内层实现交给成员保存，后续查询共用这一份身份状态。
  explicit DecoratedApplier(DecorateeT&& decoratee)
    : decoratee(std::forward<DecorateeT>(decoratee)) {
  }

  // 默认以认证身份提供的所有者填充请求的 ACL 归属。
  ACLOwner get_aclowner() const override {
    return get_decoratee().get_aclowner();
  }

  // 保留内层对用户、租户及协议特有 ACL 项的匹配规则。
  uint32_t get_perms_from_aclspec(const DoutPrefixProvider* dpp, const aclspec_t& aclspec) const override {
    return get_decoratee().get_perms_from_aclspec(dpp, aclspec);
  }

  // 基础装饰器沿用内层管理员判定。
  bool is_admin() const override {
    return get_decoratee().is_admin();
  }

  // 由认证身份判断归属，不能仅凭请求指定的账户认定所有权。
  bool is_owner_of(const rgw_owner& o) const override {
    return get_decoratee().is_owner_of(o);
  }

  // 根身份资格仍由内层账户信息决定。
  bool is_root() const override {
    return get_decoratee().is_root();
  }

  // 第三方账户分支据此识别匿名访问。
  bool is_anonymous() const override {
    return get_decoratee().is_anonymous();
  }

  // 将内层给出的权限上限交给请求状态。
  uint32_t get_perm_mask() const override {
    return get_decoratee().get_perm_mask();
  }

  // 保留原认证来源的类型标识。
  uint32_t get_identity_type() const override {
    return get_decoratee().get_identity_type();
  }

  // 内层没有调用者 ARN 时继续返回空值。
  std::optional<rgw::ARN> get_caller_identity() const override {
    return get_decoratee().get_caller_identity();
  }

  // 账户名称取自身份，独立于本次操作加载的用户。
  std::string get_acct_name() const override {
    return get_decoratee().get_acct_name();
  }

  // 沿用内层子用户范围，避免丢失凭据对应的限制。
  std::string get_subuser() const override {
    return get_decoratee().get_subuser();
  }

  // 策略中的主体仍与原认证身份匹配。
  bool is_identity(const Principal& p) const override {
    return get_decoratee().is_identity(p);
  }

  void to_str(std::ostream& out) const override {
    get_decoratee().to_str(out);
  }

  // 默认借用内层租户名，系统请求可覆盖该选择。
  const std::string& get_tenant() const override {
    return get_decoratee().get_tenant();
  }

  // 透传可选的账户元数据，普通用户可以没有关联账户。
  const std::optional<RGWAccountInfo>& get_account() const override {
    return get_decoratee().get_account();
  }

  // 默认把内层加载出的用户交给请求独占。
  auto load_acct_info(const DoutPrefixProvider* dpp) const -> std::unique_ptr<rgw::sal::User> override {  /* out */
    return get_decoratee().load_acct_info(dpp);
  }

  // 继续执行内层对请求上下文的补充。
  void modify_request_state(const DoutPrefixProvider* dpp, req_state * s) const override {     /* in/out */
    return get_decoratee().modify_request_state(dpp, s);
  }

  void write_ops_log_entry(rgw_log_entry& entry) const override {
    return get_decoratee().write_ops_log_entry(entry);
  }
};


// Swift 可在其他账户下操作，权限检查仍交给原身份。
template <typename T>
class ThirdPartyAccountApplier : public DecoratedApplier<T> {
  // 借用存储驱动解析目标用户，生命周期由网关管理。
  rgw::sal::Driver* driver;
  // 保存请求路径选定的账户，避免依赖后续路径解析状态。
  const rgw_user acct_user_override;

public:
  /* A value representing situations where there is no requested account
   * override. In other words, acct_user_override will be equal to this
   * constant where the request isn't a cross-tenant one. */
  // 空用户表示沿用认证身份自己的账户。
  static const rgw_user UNKNOWN_ACCT;

  // 将目标账户与内层身份分开保存，直到应用身份时才查用户。
  template <typename U>
  ThirdPartyAccountApplier(rgw::sal::Driver* driver,
                           const rgw_user &acct_user_override,
                           U&& decoratee)
    : DecoratedApplier<T>(std::move(decoratee)),
      driver(driver),
      acct_user_override(acct_user_override) {
  }

  void to_str(std::ostream& out) const override;
  // 返回操作所用的用户，跨账户时不代建缺失的目标。
  auto load_acct_info(const DoutPrefixProvider* dpp) const -> std::unique_ptr<rgw::sal::User> override;   /* out */
};

/* static declaration: UNKNOWN_ACCT will be an empty rgw_user that is a result
 * of the default construction. */
// 默认构造的空标识供各模板实例判断是否指定目标。
template <typename T>
const rgw_user ThirdPartyAccountApplier<T>::UNKNOWN_ACCT;

template <typename T>
void ThirdPartyAccountApplier<T>::to_str(std::ostream& out) const
{
  out << "rgw::auth::ThirdPartyAccountApplier(" + acct_user_override.to_str() + ")"
      <<   " -> ";
  DecoratedApplier<T>::to_str(out);
}

// 根据路径目标与认证身份的关系选择写入请求的用户。
template <typename T>
auto ThirdPartyAccountApplier<T>::load_acct_info(const DoutPrefixProvider* dpp) const -> std::unique_ptr<rgw::sal::User>
{
  // 各分支都将用户对象的所有权交给调用方。
  std::unique_ptr<rgw::sal::User> luser;
  // 未指定目标时由内层完成自身账户的加载。
  if (UNKNOWN_ACCT == acct_user_override) {
    /* There is no override specified by the upper layer. This means that we'll
     * load the account owned by the authenticated identity (aka auth_user). */
    luser = DecoratedApplier<T>::load_acct_info(dpp);
  } else if (DecoratedApplier<T>::is_owner_of(acct_user_override)) {
    // 显式指向自己的账户也走内层，保留远端身份的账户初始化逻辑。
    /* The override has been specified but the account belongs to the authenticated
     * identity. We may safely forward the call to a next stage. */
    luser = DecoratedApplier<T>::load_acct_info(dpp);
  } else if (this->is_anonymous()) {
    // 匿名访问只借用目标租户范围，用户标识仍为匿名。
    /* If the user was authed by the anonymous engine then scope the ANON user
     * to the correct tenant */
    // 先取得匿名用户句柄，再设置本次请求使用的租户。
    luser = driver->get_user(rgw_user(RGW_USER_ANON_ID));
    // 省略租户时以目标账户名推导隐式租户。
    if (acct_user_override.tenant.empty())
      luser->get_info().user_id = rgw_user(acct_user_override.id, RGW_USER_ANON_ID);
    else
      // 已给出租户时优先采用显式值。
      luser->get_info().user_id = rgw_user(acct_user_override.tenant, RGW_USER_ANON_ID);
  } else {
    // 其余跨账户请求必须读到已有的目标用户。
    /* Compatibility mechanism for multi-tenancy. For more details refer to
     * load_acct_info method of rgw::auth::RemoteApplier. */
    std::unique_ptr<rgw::sal::User> user;

    // 仅对没有显式租户的目标尝试兼容布局。
    if (acct_user_override.tenant.empty()) {
      // 先按租户名和用户 ID 相同的形式构造候选键。
      const rgw_user tenanted_uid(acct_user_override.id, acct_user_override.id);
      // 取得句柄后还要从后端加载，才能确认候选用户存在。
      user = driver->get_user(tenanted_uid);

      // 首次读取的任何负值都会落到原始键查询。
      if (user->load_user(dpp, null_yield) >= 0) {
        // the user_info in luser is initialized by user->load_user(...)
        // 克隆已加载的信息并立即返回，避免再用原始键覆盖结果。
        luser = user->clone();
        /* Succeeded. */
        return luser;
      }
    }

    // 显式租户或兼容查询失败时按请求给出的完整标识查找。
    user = driver->get_user(acct_user_override);
    // 此次同步加载的返回码决定最终失败原因。
    const int ret = user->load_user(dpp, null_yield);
    // 查找失败时终止身份应用，不回退到调用者自己的账户。
    if (ret < 0) {
      /* We aren't trying to recover from ENOENT here. It's supposed that creating
       * someone else's account isn't a thing we want to support in this filter. */
      // 目标不存在时对上层报告拒绝访问。
      if (ret == -ENOENT) {
        throw -EACCES;
      } else {
        // 其他后端错误保留原码交给策略层捕获。
        throw ret;
      }
    }
    // the user_info in luser is initialized by user->load_user(...)
    // 将已读出的目标用户复制给请求，局部查询句柄随函数释放。
    luser = user->clone();
  }
  return luser;
}

// Swift 工厂用这一层把路径账户选择放在系统请求处理之外。
template <typename T> static inline
ThirdPartyAccountApplier<T> add_3rdparty(rgw::sal::Driver* driver,
                                         const rgw_user &acct_user_override,
                                         T&& t) {
  return ThirdPartyAccountApplier<T>(driver, acct_user_override,
                                     std::forward<T>(t));
}


// 系统请求可指定有效所有者，已代入其他身份的请求保留该身份的权限。
template <typename T>
class SysReqApplier : public DecoratedApplier<T> {
  // 保存构造时传入的网关上下文指针。
  CephContext* const cct;
  // 借用驱动读取系统参数指向的用户或账户。
  rgw::sal::Driver* driver;
  // 引用当前请求的参数表，身份应用期间该表必须存活。
  const RGWHTTPArgs& args;
  // 未判定与明确非系统用户分开，便于外层跳过加载时补查。
  mutable boost::tribool is_system = boost::logic::indeterminate;
  // 标明上游已完成身份代入，避免再次切换用户或额外提权。
  mutable bool is_impersonating;
  // 仅指定系统目标时保存覆盖后的 ACL 所有者。
  mutable std::optional<ACLOwner> effective_owner;
  // 单独保存目标租户，空字符串也能表示一次有效覆盖。
  mutable std::optional<std::string> effective_tenant;

public:
  // 绑定请求参数，默认等待加载用户后再判断系统资格。
  template <typename U>
  SysReqApplier(CephContext* const cct,
		rgw::sal::Driver* driver,
                const req_state* const s,
                U&& decoratee,
                bool is_impersonating = false)
    : DecoratedApplier<T>(std::forward<T>(decoratee)),
      cct(cct),
      driver(driver),
      args(s->info.args),
      is_impersonating(is_impersonating) {
    // 已代入身份时信任上游对系统调用者的检查。
    if (is_impersonating) {
      // we only accept impersonated requests from a system user
      is_system = true;
    }
  }

  void to_str(std::ostream& out) const override;
  // 解析系统目标并返回本次操作应使用的用户。
  auto load_acct_info(const DoutPrefixProvider* dpp) const -> std::unique_ptr<rgw::sal::User> override;   /* out */
  // 在请求状态中公开系统参数并继续内层初始化。
  void modify_request_state(const DoutPrefixProvider* dpp, req_state* s) const override;       /* in/out */

  // 策略应用结束时优先返回系统参数选中的所有者。
  ACLOwner get_aclowner() const override {
    // 目标可以是用户，也可以是账户 ID。
    if (effective_owner) {
      return *effective_owner;
    }
    // 未覆盖时仍按原身份生成所有者。
    return DecoratedApplier<T>::get_aclowner();
  }

  // 目标租户与操作用户可能来自不同的元数据。
  const std::string& get_tenant() const override {
    // 以可选值是否存在区分未覆盖与显式空租户。
    if (effective_tenant) {
      return *effective_tenant;
    }
    // 没有目标时借用内层租户。
    return DecoratedApplier<T>::get_tenant();
  }

  // 只有未代入其他身份的系统请求才在本层直接获得管理员资格。
  bool is_admin() const override {
    // 未判定的三态值不会进入直接放行分支。
    if (is_system && !is_impersonating) {
      return true;
    }

    // 代入身份仍可能凭自身权限成为管理员。
    return DecoratedApplier<T>::is_admin();
  }
};

template <typename T>
void SysReqApplier<T>::to_str(std::ostream& out) const
{
  out << "rgw::auth::SysReqApplier";
  if (effective_owner) {
    out << '(' << effective_owner->id << ')';
  }
  out << " -> ";
  DecoratedApplier<T>::to_str(out);
}

// 先加载内层用户，再决定能否根据系统参数更换操作目标。
template <typename T>
auto SysReqApplier<T>::load_acct_info(const DoutPrefixProvider* dpp) const -> std::unique_ptr<rgw::sal::User>
{
  // 从内层取得用户及其系统标志，普通请求不能自行声明系统资格。
  std::unique_ptr<rgw::sal::User> user = DecoratedApplier<T>::load_acct_info(dpp);

  // skip loading the account info if we already have it through impersonation
  // 已代入的用户就是操作目标，跳过系统参数中的二次选择。
  if (is_impersonating) {
    return user;
  }

  // 保存判定结果供后续修改请求状态时复用。
  is_system = user->get_info().system;
  // 仅系统用户可以解释保留参数中的目标标识。
  if (is_system) {
    //ldpp_dout(dpp, 20) << "system request" << dendl;

    // 从尚未公开的系统参数表读取目标。
    std::string str = args.sys_get(RGW_SYS_PARAM_PREFIX "uid");
    // 空值保留当前用户及原 ACL 所有者。
    if (!str.empty()) {
      // 为本次覆盖建立独立的所有者记录。
      effective_owner.emplace();

      // 按标识格式区分用户与账户，决定查询哪类元数据。
      effective_owner->id = parse_owner(str);

      // 用户目标同时替换操作用户、所有者名称和租户。
      if (const auto* uid = std::get_if<rgw_user>(&effective_owner->id); uid) {
        // 以解析出的完整用户标识取得新句柄。
        user = driver->get_user(*uid);
        // 加载失败统一拒绝，避免以原系统用户继续操作。
        if (user->load_user(dpp, null_yield) < 0) {
          //ldpp_dout(dpp, 0) << "User lookup failed!" << dendl;
          throw -EACCES;
        }
        // 从已加载的用户补足 ACL 展示名。
        effective_owner->display_name = user->get_display_name();
        // 用户分支直接采用目标标识中的租户。
        effective_tenant = uid->tenant;
      } else if (const auto* id = std::get_if<rgw_account_id>(&effective_owner->id); id) {
        // 账户目标只覆盖所有者和租户，保留内层返回的操作用户。
        RGWAccountInfo info;
        rgw::sal::Attrs attrs;
        RGWObjVersionTracker objv;
        // 按账户 ID 读取租户，属性和版本只作为本次查询的输出。
        int r = driver->load_account_by_id(dpp, null_yield, *id, info, attrs, objv);
        // 无法确认账户时与用户查询失败一样拒绝应用身份。
        if (r < 0) {
          throw -EACCES;
        }
        // 后续租户查询使用账户记录中的值。
        effective_tenant = info.tenant;
      }
    }
  }
  return user;
}

// 将系统资格应用到请求，兼容外层直接选取第三方用户的路径。
template <typename T>
void SysReqApplier<T>::modify_request_state(const DoutPrefixProvider* dpp, req_state* const s) const
{
  // 外层未调用本层加载函数时仍需核实原调用者的系统资格。
  if (boost::logic::indeterminate(is_system)) {
    // 此处只保留判定副作用，临时用户不会替换已选的请求用户。
    std::unique_ptr<rgw::sal::User> unused_user{ load_acct_info(dpp) };
  }

  // 仅已确认的系统请求可让后续操作看到保留参数。
  if (is_system) {
    // 将系统参数并入普通参数可见范围。
    s->info.args.set_system();
    // 记录系统请求标志供后续权限检查使用。
    s->system_request = true;
  }
  // 系统标志就绪后仍须让内层写入身份相关状态。
  DecoratedApplier<T>::modify_request_state(dpp, s);
}

// 工厂按调用方传入的代入标志封装身份，默认按普通用户加载。
template <typename T> static inline
SysReqApplier<T> add_sysreq(CephContext* const cct,
			    rgw::sal::Driver* driver,
                            const req_state* const s,
                            T&& t,
                            bool is_impersonating = false) {
  return SysReqApplier<T>(cct, driver, s, std::forward<T>(t), is_impersonating);
}

} /* namespace auth */
} /* namespace rgw */
