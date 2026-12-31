// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2022 Red Hat, Inc
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include <vector>
#include <map>
#include <string>
#include <thread>

#include "common/async/context_pool.h"

#include "rgw_common.h"
#include "rgw_rest.h"
#include "rgw_frontend.h"
#include "rgw_period_pusher.h"
#include "rgw_realm_reloader.h"
#include "rgw_ldap.h"
#include "rgw_lua.h"
#ifdef WITH_RADOSGW_RADOS
#include "rgw_dedup.h"
#endif
#ifdef WITH_RADOSGW_LANCEDB
#include "rgw_s3vector_background.h"
#endif
#include "rgw_dmclock_scheduler_ctx.h"
#include "rgw_ratelimit.h"


// 把站点重载期间需要停用的前端和后台任务组合成一个暂停接口。
class RGWPauser : public RGWRealmReloader::Pauser {
  // 只保存参与者指针，各组件由应用或其他持有者管理寿命。
  std::vector<Pauser*> pausers;

public:
  // 销毁列表不会删除其中的参与者。
  ~RGWPauser() override = default;

  // 按注册顺序追加，调用者需保证指针在重载期间有效。
  void add_pauser(Pauser* pauser) {
    pausers.push_back(pauser);
  }

  // 依次让各参与者暂停对旧驱动的使用。
  void pause() override {
    std::for_each(pausers.begin(), pausers.end(), [](Pauser* p){p->pause();});
  }
  // 将重新加载后的同一驱动传给所有参与者。
  void resume(rgw::sal::Driver* driver) override {
    std::for_each(pausers.begin(), pausers.end(), [driver](Pauser* p){p->resume(driver);});
  }

};

// 启用向量服务时，用适配器将其暂停和恢复函数接入重载流程。
#ifdef WITH_RADOSGW_LANCEDB
class S3VectorPauser : public RGWRealmReloader::Pauser {
  const DoutPrefixProvider* dpp;
public:
  S3VectorPauser(const DoutPrefixProvider* dpp) : dpp(dpp) {}
  void pause() override {
    rgw::s3vector::pause();
  }
  void resume(rgw::sal::Driver* driver) override {
    rgw::s3vector::resume(dpp, driver);
  }
};
#endif

namespace rgw {

namespace lua { class Background; }
#ifdef WITH_RADOSGW_RADOS
namespace dedup{ class Background; }
#endif
namespace sal { class ConfigStore; }

// Distinguishes how the RGW instance was constructed
// 区分独立进程和嵌入库，供启动阶段判断可用的前端类型。
enum class InstanceType {
  Daemon,   // Standalone daemon process (e.g., radosgw)
  Library   // Library instance (e.g., librgw for NFS/SMB)
};

// Identifies the protocol/frontend being served
// 协议决定前端配置键和服务注册名。
enum class ProtocolType {
  HTTP_S3,  // HTTP/S3 frontend (beast/civetweb) - daemon only
  NFS,      // NFS protocol - library only
  SMB       // SMB protocol - library only
};

class RGWLib;
// 集中持有跨请求复用的服务，前端从共享环境取得路由和认证策略。
class AppMain {
  /* several components should be initalized only if librgw is
    * also serving HTTP */
  // 记录解析出的前端是否提供 HTTP，供依赖 HTTP 的组件判断。
  bool have_http_frontend{false};
  // 保存第一阶段传入的实例来源，默认按守护进程处理。
  InstanceType instance_type{InstanceType::Daemon};
  // 未指定协议时按 HTTP 选择配置。
  ProtocolType protocol_type{ProtocolType::HTTP_S3};

  // 保存前端实例，关闭时先通知停止，再等待退出并释放。
  std::vector<RGWFrontend*> fes;
  // 保留前端配置直至使用它们的前端被销毁。
  std::vector<RGWFrontendConfig*> fe_configs;
  // 以框架名索引配置，允许同一框架配置多个实例。
  std::multimap<string, RGWFrontendConfig*> fe_map;
  // 持有按目录认证配置创建的辅助对象。
  std::unique_ptr<rgw::LDAPHelper> ldh;
  // 协议管理器注册在此，第二阶段把它的地址写入请求环境。
  RGWREST rest;
  // 应用拥有后台脚本对象，请求环境只借用其指针。
  std::unique_ptr<rgw::lua::Background> lua_background;
#ifdef WITH_RADOSGW_LANCEDB
  std::unique_ptr<S3VectorPauser> s3vector_pauser;
#endif
#ifdef WITH_RADOSGW_RADOS
  std::unique_ptr<rgw::dedup::Background> dedup_background;
#endif
  // 认证策略引用隐式租户配置，关闭时需注销配置观察者。
  std::unique_ptr<rgw::auth::ImplicitTenants> implicit_tenant_context;
  // 为异步前端提供请求调度配置。
  std::unique_ptr<rgw::dmclock::SchedulerCtx> sched_ctx;
  // 请求环境借用此限流器，供操作执行前检查配额。
  std::unique_ptr<ActiveRateLimiter> ratelimiter;
  // 记录向服务映射注册的元数据，重载时也会传入。
  std::map<std::string, std::string> service_map_meta;
  // wow, realm reloader has a lot of parts
  // 消费站点变更并协调驱动切换，销毁时仍可能使用暂停接口。
  std::unique_ptr<RGWRealmReloader> reloader;
#ifdef WITH_RADOSGW_RADOS
  std::unique_ptr<RGWPeriodPusher> pusher;
#endif
  // 封装前端集合的暂停与恢复。
  std::unique_ptr<RGWFrontendPauser> fe_pauser;
  // 接收当前站点所属域的变更通知。
  std::unique_ptr<RGWRealmWatcher> realm_watcher;
  // 汇集本实例实际启动的可暂停组件。
  std::unique_ptr<RGWPauser> rgw_pauser;
  // 拥有配置存储实例，环境中的同名指针只作借用。
  std::unique_ptr<sal::ConfigStore> cfgstore;
  // 存储初始化装入站点信息，协议注册和重载共用它。
  SiteConfig site;
  // 借用调用方提供的上下文和日志前缀。
  const DoutPrefixProvider* dpp;
  // 把驱动、路由、认证注册表和脚本环境一起交给前端。
  RGWProcessEnv env;
  class AdminSocketHook* heap_profiler_hook{nullptr};
  void unregister_heap_profiler_hook(); // idempotent; used by shutdown() and ~AppMain()
  std::jthread heap_releaser;

  // 将线程池的创建推迟到首次访问，避免在应用构造时启动线程。
  class IOContextPoolHolder {
  private:
    // 未构造时为空，之后所有访问都返回同一个池。
    std::optional<ceph::async::io_context_pool> pool_;
    // 首次建池时通过它读取线程数。
    const DoutPrefixProvider* dpp_;

  public:
    // 构造阶段仅记录上下文来源。
    explicit IOContextPoolHolder(const DoutPrefixProvider* dpp) : dpp_(dpp) {};
    // 禁止复制持有者，避免重复管理同一组执行线程。
    IOContextPoolHolder(const IOContextPoolHolder&) = delete;
    IOContextPoolHolder& operator=(const IOContextPoolHolder&) = delete;

    // 按配置创建线程并标记其为异步执行线程。
    ceph::async::io_context_pool& get();
    // 需要引用参数的驱动和前端通过解引用取得线程池。
    ceph::async::io_context_pool& operator*() { return get(); }
    // 访问执行器或停止线程池时也走同一延迟初始化入口。
    ceph::async::io_context_pool* operator->() { return std::addressof(get()); }
  };

  // 驱动与前端复用此线程池，关闭时等待其停止后才释放前端。
  IOContextPoolHolder context_pool;

public:
  // Helper methods for instance and protocol handling
  // 依据第一阶段记录的实例来源判断是否嵌入库。
  bool is_library_instance() const;
  // 检查协议枚举，实际前端配置另由下方的查询接口报告。
  bool is_http_protocol() const;
  // 选择对应协议的配置项前缀。
  std::string get_config_prefix() const;
  // 返回上报服务映射使用的协议名称。
  std::string get_frontend_name() const;

  // 保存外部上下文并准备延迟创建的执行环境。
  AppMain(const DoutPrefixProvider* dpp);
  // 析构负责清理残留的分析钩子，完整停机由调用者显式发起。
  ~AppMain();

  // 前端退出后调用传入的信号清理函数，库模式可沿用空操作。
  void shutdown(std::function<void(void)> finalize_async_signals
	       = []() { /* nada */});

  // 返回配置存储的借用指针，关闭时会重置其所有者。
  sal::ConfigStore* get_config_store() const {
    return cfgstore.get();
  }
  // 从共享环境读取当前驱动，重载后应重新获取。
  rgw::sal::Driver* get_driver() {
    return env.driver;
  }

  // 未启用目录服务时可返回空指针。
  rgw::LDAPHelper* get_ldh() {
    return ldh.get();
  }

  // 根据实例和协议解析前端配置，供第二阶段实例化。
  void init_frontends1(InstanceType inst_type = InstanceType::Daemon,
                       ProtocolType proto_type = ProtocolType::HTTP_S3);
  // 在工作线程启动前应用处理器亲和性设置。
  void init_numa();
  // 装入站点配置并向共享环境发布驱动，负值阻止后续启动。
  int init_storage();
  void init_perfcounters();
  // defined in rgw_heap_profiler.cc, which only the radosgw executable
  // builds: librgw must not call these, or it would need libtcmalloc
  void init_heap_profiler();
  void init_heap_release();
  // 为需要向外发起请求的组件准备全局客户端。
  void init_http_clients();
  // 在存储就绪后注册配置允许的协议路由。
  void cond_init_apis();
  // 按配置创建并初始化目录认证辅助对象。
  void init_ldap();
  // 将操作记录的输出端装入进程环境。
  void init_opslog();
  // 建立认证策略并启动前端，库实例可接收新建的库前端指针。
  int init_frontends2(RGWLib* rgwlib = nullptr);
  void init_tracepoints();
  // 从驱动获取脚本管理器并配置后台执行环境。
  void init_lua();
  // 为加密操作准备进程共享的密钥缓存。
  void init_kms_cache();
#ifdef WITH_RADOSGW_LANCEDB
  void init_s3vector();
#endif
#ifdef WITH_RADOSGW_RADOS
  void init_dedup();
#endif

  // 返回配置解析阶段记录的 HTTP 前端存在标志。
  bool have_http() {
    return have_http_frontend;
  }

  static OpsLogFile* ops_log_file;
}; /* AppMain */
} // namespace rgw

// 开启该路由的操作日志并返回原指针，便于直接注册。
static inline RGWRESTMgr *set_logging(RGWRESTMgr* mgr)
{
  mgr->set_logging(true);
  return mgr;
}

// 使用 RADOS 时由同步模块按协议选择过滤器，无模块或无 RADOS 时沿用原管理器。
#ifdef WITH_RADOSGW_RADOS
static inline RGWRESTMgr *rest_filter(rgw::sal::Driver* driver, int dialect, RGWRESTMgr* orig)
{
  RGWSyncModuleInstanceRef sync_module = driver->get_sync_module();
  if (sync_module) {
    return sync_module->get_rest_filter(dialect, orig);
  } else {
    return orig;
  }
}
#else
// sync modules (and their REST filters) are a RADOS-only feature; the
// complete RGWSyncModuleInstance type lives in the rados driver, so avoid
// referring to it in no-RADOS builds
static inline RGWRESTMgr *rest_filter(rgw::sal::Driver*, int, RGWRESTMgr* orig)
{
  return orig;
}
#endif

