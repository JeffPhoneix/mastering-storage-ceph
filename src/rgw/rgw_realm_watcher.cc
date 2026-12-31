// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_realm_watcher.h"

// 基类只销毁引用表，订阅者仍由网关主程序管理。
RGWRealmWatcher::~RGWRealmWatcher()
{
}

// 网关启动时分别登记周期推送和配置重载的接收者。
void RGWRealmWatcher::add_watcher(RGWRealmNotify type, Watcher& watcher)
{
  // 重复键插入失败时保留原引用，接口不向调用方报告冲突。
  watchers.emplace(type, watcher);
}
