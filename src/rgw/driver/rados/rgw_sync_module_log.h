// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "rgw_sync_module.h"

// 以注册名“log”接收同步事件，实例负责提供对象回调。
class RGWLogSyncModule : public RGWSyncModule {
public:
  RGWLogSyncModule() {}
  // 区域服务用此结果决定是否启用数据导出及相应的后台日志裁剪。
  bool supports_data_export() override {
    return false;
  }
  // 将配置交给新实例，由调用方的共享引用接管。
  int create_instance(const DoutPrefixProvider *dpp, CephContext *cct, const JSONFormattable& config, RGWSyncModuleInstanceRef *instance) override;
};
