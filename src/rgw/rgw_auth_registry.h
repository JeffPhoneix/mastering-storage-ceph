// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <functional>
#include <memory>
#include <ostream>
#include <type_traits>
#include <utility>

#include "rgw_auth.h"
#include "rgw_auth_s3.h"
#include "rgw_swift_auth.h"
#include "rgw_rest_sts.h"

namespace rgw {
namespace auth {

/* A class aggregating the knowledge about all Strategies in RadosGW. It is
 * responsible for handling the dynamic reconfiguration on e.g. realm update. */
// 按协议持有认证策略，请求处理器从同一注册表借用对应入口。
class StrategyRegistry {
  // 以签名解析方式和是否启用匿名访问组合 S3 策略，默认关闭匿名入口。
  template <class AbstractorT,
            bool AllowAnonAccessT = false>
  using s3_strategy_t = \
    rgw::auth::s3::AWSAuthStrategy<AbstractorT, AllowAnonAccessT>;

  // 常规 S3 请求先走标准解析，再按结果决定是否尝试旧客户端格式。
  struct s3_main_strategy_t : public Strategy {
    // 标准入口显式允许匿名引擎参与认证。
    using s3_main_strategy_plain_t = \
      s3_strategy_t<rgw::auth::s3::AWSGeneralAbstractor, true>;
    // 兼容入口使用 Boto2 解析规则并沿用关闭匿名的默认值。
    using s3_main_strategy_boto2_t = \
      s3_strategy_t<rgw::auth::s3::AWSGeneralBoto2Abstractor>;

    // 两个实例随注册表存活，供策略栈按引用调用。
    s3_main_strategy_plain_t s3_main_strategy_plain;
    // 兼容策略与标准策略共享驱动和隐式租户配置。
    s3_main_strategy_boto2_t s3_main_strategy_boto2;

    // 先构造两套解析策略，再按优先级注册。
    s3_main_strategy_t(CephContext* const cct,
		       const ImplicitTenants& implicit_tenant_context,
		       rgw::sal::Driver* driver)
      : s3_main_strategy_plain(cct, implicit_tenant_context, driver),
        s3_main_strategy_boto2(cct, implicit_tenant_context, driver) {
      // 标准策略成功或明确拒绝即停止，普通失败才继续。
      add_engine(Strategy::Control::SUFFICIENT, s3_main_strategy_plain);
      // 兼容策略成功可替换结果，失败则保留标准策略的原因。
      add_engine(Strategy::Control::FALLBACK, s3_main_strategy_boto2);
    }

    // 为组合策略提供固定名称以区分内部引擎。
    const char* get_name() const noexcept override {
      return "rgw::auth::StrategyRegistry::s3_main_strategy_t";
    }
  } s3_main_strategy;

  // 浏览器表单上传从表单字段提取签名，单独选择解析器。
  using s3_post_strategy_t = \
    s3_strategy_t<rgw::auth::s3::AWSBrowserUploadAbstractor>;
  // 保存表单解析后使用的认证策略。
  s3_post_strategy_t s3_post_strategy;

  // Swift 处理器共用令牌及临时链接等认证入口。
  rgw::auth::swift::DefaultStrategy swift_strategy;

  // STS 请求交给自身的默认策略。
  rgw::auth::sts::DefaultStrategy sts_strategy;

public:
  // 使用同一组上下文、租户规则和存储驱动构造各协议入口。
  StrategyRegistry(CephContext* const cct,
                   const ImplicitTenants& implicit_tenant_context,
                   rgw::sal::Driver* driver)
    : s3_main_strategy(cct, implicit_tenant_context, driver),
      s3_post_strategy(cct, implicit_tenant_context, driver),
      swift_strategy(cct, implicit_tenant_context, driver),
      sts_strategy(cct, implicit_tenant_context, driver) {
  }

  // 供常规 S3 处理器在验证请求者时使用。
  const s3_main_strategy_t& get_s3_main() const {
    return s3_main_strategy;
  }

  // 供浏览器上传操作取得表单签名策略。
  const s3_post_strategy_t& get_s3_post() const {
    return s3_post_strategy;
  }

  // Swift 处理器借用此引用，注册表需覆盖其使用期。
  const rgw::auth::swift::DefaultStrategy& get_swift() const {
    return swift_strategy;
  }

  // STS 处理器通过此入口应用请求身份。
  const rgw::auth::sts::DefaultStrategy& get_sts() const {
    return sts_strategy;
  }

  // 将整组策略的所有权交给创建注册表的调用方。
  static std::unique_ptr<StrategyRegistry>
  create(CephContext* const cct,
         const ImplicitTenants& implicit_tenant_context,
         rgw::sal::Driver* driver) {
    return std::make_unique<StrategyRegistry>(cct, implicit_tenant_context, driver);
  }
};

} /* namespace auth */
} /* namespace rgw */

// 网关环境通过此别名引用协议策略集合。
using rgw_auth_registry_t = rgw::auth::StrategyRegistry;
// 独占指针管理整组策略的生命周期。
using rgw_auth_registry_ptr_t = std::unique_ptr<rgw_auth_registry_t>;
