// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "driver/rados/rgw_service.h"
#include "rgw_sync_module.h"

class RGWSI_Zone;

class RGWSyncModulesManager;

// 将可查询的同步模块注册表与本站实际使用的实例分开管理。
class RGWSI_SyncModules : public RGWServiceInstance
{
  // 服务独占管理器，初始化后即可按远端类型查询导出能力。
  RGWSyncModulesManager *sync_modules_manager{nullptr};
  // 保存本站实例的共享引用，驱动可复制引用延长实例寿命。
  RGWSyncModuleInstanceRef sync_module;

  // 集中保存创建实例时需要回查的服务依赖。
  struct Svc {
    // 借用站点服务，等它装入配置后再读取类型和参数。
    RGWSI_Zone *zone{nullptr};
  } svc;

public:
  // 构造时只绑定上下文，服务间的引用由后续初始化补齐。
  RGWSI_SyncModules(CephContext *cct): RGWServiceInstance(cct) {}
  // 销毁注册表，实例按共享引用计数释放。
  ~RGWSI_SyncModules();

  // 返回借用指针，调用者无需为查询模块能力创建实例。
  RGWSyncModulesManager *get_manager() {
    return sync_modules_manager;
  }

  // 在站点解析同步策略前注册内置模块。
  void init(RGWSI_Zone *zone_svc);
  // 按本站配置创建实例，失败时向站点启动路径返回负错误码。
  int do_start(optional_yield, const DoutPrefixProvider *dpp) override;

  // 返回成员引用，跨服务保留实例时应复制共享指针。
  RGWSyncModuleInstanceRef& get_sync_module() { return sync_module; }
};
