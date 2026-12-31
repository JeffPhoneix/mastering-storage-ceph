// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-

#pragma once

#include <string>

// @ConfigTracker is queried to see if any added observers is tracking one or
// more changed settings.
//
// this class is introduced in hope to decouple @c md_config_t from any instantiated
// class of @c ObserverMgr, as what the former wants is but @c is_tracking(), and to
// make ObserverMgr a template parameter of md_config_t's methods just complicates
// the dependencies between header files, and slows down the compiling.
// 配置写入方只查询订阅状态，具体的回调类型由代理选择。
class ConfigTracker {
public:
  // 允许通过跟踪接口析构具体的观察者管理器。
  virtual ~ConfigTracker() = default;
  // 运行期写入检查使用规范键名，任一观察者订阅即可返回真。
  virtual bool is_tracking(const std::string& name) const = 0;
};
