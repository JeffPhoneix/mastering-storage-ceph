// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <memory>

#include "rgw_auth_registry.h"
#include "rgw_kms_cache.h"

class ActiveRateLimiter;
class OpsLogSink;
class RGWREST;

namespace rgw {
  class SiteConfig;
}
namespace rgw::auth {
  class StrategyRegistry;
}
namespace rgw::lua {
  class Background;
}
namespace rgw::dedup {
  class Background;
}
namespace rgw::sal {
  class ConfigStore;
  class Driver;
  class LuaManager;
}

#ifdef WITH_ARROW_FLIGHT
namespace rgw::flight {
  class FlightServer;
  class FlightStore;
}
#endif

// 前端共享脚本读取入口和可选的后台脚本环境。
struct RGWLuaProcessEnv {
  // 后台任务由外部持有，存在时请求脚本可访问其共享表。
  rgw::lua::Background* background = nullptr;
  // 环境持有脚本管理器，按租户和执行阶段查找脚本或字节码。
  std::unique_ptr<rgw::sal::LuaManager> manager;
};

// 每个请求通过 req_state 引用这组服务，前端须在分发前装配所需依赖。
struct RGWProcessEnv {
  // 请求前置、授权后和请求收尾脚本共用这组资源。
  RGWLuaProcessEnv lua;
  // 配置存储为域变更监听和周期配置推送提供访问入口。
  rgw::sal::ConfigStore* cfgstore = nullptr;
  // 借用存储驱动创建请求标识、用户句柄并读取限流配置。
  rgw::sal::Driver* driver = nullptr;
  // 当前站点配置提供所属域等多站点信息。
  rgw::SiteConfig* site = nullptr;
  // REST 路由器按前端前缀和请求路径选择协议处理器。
  RGWREST *rest = nullptr;
  // 环境持有操作日志输出端，收尾时按路由的日志开关使用。
  std::unique_ptr<OpsLogSink> olog;
  // 协议处理器和操作从同一注册表选取认证策略。
  std::unique_ptr<rgw::auth::StrategyRegistry> auth_registry;
  // 请求开始时从这里取得当前限流表的共享引用。
  ActiveRateLimiter* ratelimiting = nullptr;
  // 对象加解密路径借用此缓存获取或恢复密钥。
  std::unique_ptr<rgw::kms::KMSCache> kms_cache;

#ifdef WITH_ARROW_FLIGHT
  // managed by rgw:flight::FlightFrontend in rgw_flight_frontend.cc
  rgw::flight::FlightServer* flight_server = nullptr;
  rgw::flight::FlightStore* flight_store = nullptr;
#endif
};

