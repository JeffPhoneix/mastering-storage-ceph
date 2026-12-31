// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "svc_sync_modules.h"
#include "svc_zone.h"

#include "rgw_sync_module.h"
#include "rgw_zone.h"
#include "include/container_ios.h"

#define dout_subsys ceph_subsys_rgw

// 装配服务时先建立注册表，此时无需站点配置就绪。
void RGWSI_SyncModules::init(RGWSI_Zone *zone_svc)
{
  // 保存反向依赖，供站点启动过程中回读配置。
  svc.zone = zone_svc;
  // 为这组服务单独分配管理器，析构时配对释放。
  sync_modules_manager = new RGWSyncModulesManager();
  // 注册内置类型，其中默认的 rgw 模块还接受空名称。
  rgw_register_sync_modules(sync_modules_manager);
}

// 站点装入公开配置和本地参数后，才按类型实例化模块。
int RGWSI_SyncModules::do_start(optional_yield, const DoutPrefixProvider *dpp)
{
  // 从公开配置取得本站对外声明的同步类型。
  auto& zone_public_config = svc.zone->get_zone();

  // 管理器持锁查表并复制模块引用，释放表锁后用本站私有参数创建实例。
  int ret = sync_modules_manager->create_instance(dpp, cct, zone_public_config.tier_type, svc.zone->get_zone_params().tier_config, &sync_module);
  // 查表或模块自身初始化失败都会中断本站启动。
  if (ret < 0) {
    ldpp_dout(dpp, -1) << "ERROR: failed to start sync module instance, ret=" << ret << dendl;
    // 名称未注册会返回此错误，列出的候选名省略默认模块的空别名。
    if (ret == -ENOENT) {
      ldpp_dout(dpp, -1) << "ERROR: " << zone_public_config.tier_type 
        << " sync module does not exist. valid sync modules: " 
        << sync_modules_manager->get_registered_module_names()
        << dendl;
    }
    // 保留具体错误码，未知类型不会自动改用默认模块。
    return ret;
  }

  ldpp_dout(dpp, 20) << "started sync module instance, tier type = " << zone_public_config.tier_type << dendl;

  // 此时实例已创建，按来源启动同步线程由 RADOS 驱动负责。
  return 0;
}

// 释放本服务分配的管理器，其他持有者仍可保留实例引用。
RGWSI_SyncModules::~RGWSI_SyncModules()
{
  delete sync_modules_manager;
}

