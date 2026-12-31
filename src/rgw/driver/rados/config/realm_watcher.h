// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "rgw_realm_watcher.h"
#include "include/rados/librados.hpp"

// 启动监听时由调用方提供日志上下文。
class DoutPrefixProvider;
// 领域提供监听所需的存储池与控制对象名。
class RGWRealm;

namespace rgw::rados {

// 将 RADOS 的对象通知转交给按领域事件类型注册的观察者。
class RadosRealmWatcher : public RGWRealmWatcher,
                          public librados::WatchCtx2 {
 public:
  // 借用配置存储的客户端尝试注册，构造成功仍可能处于未监听状态。
  RadosRealmWatcher(const DoutPrefixProvider* dpp, CephContext* cct,
                    librados::Rados& rados, const RGWRealm& realm);
  // 销毁时撤销仍登记的监听并关闭池上下文。
  ~RadosRealmWatcher() override;

  // 只接收当前句柄的通知，先应答再按消息顺序分派。
  /// respond to realm notifications by calling the appropriate watcher
  void handle_notify(uint64_t notify_id, uint64_t cookie,
                     uint64_t notifier_id, bufferlist& bl) override;

  // 仅当前监听的错误会触发一次重新注册。
  /// reestablish the watch if it gets disconnected
  void handle_error(uint64_t cookie, int err) override;

 private:
  // 回调期间借用网关上下文，供错误记录和池配置查询使用。
  CephContext *const cct;

  // 从注册到停止复用同一个池上下文，通知应答也通过它发送。
  librados::IoCtx pool_ctx;
  // 由 watch2 填入的注册句柄，用于核对回调携带的 cookie 和取消监听。
  uint64_t watch_handle = 0;
  // 初次注册成功后保存控制对象名，空串表示停止时无需再注销。
  std::string watch_oid;

  // 打开领域池并以当前实例为回调对象，失败时返回底层错误。
  int watch_start(const DoutPrefixProvider* dpp,
                  librados::Rados& rados,
                  const RGWRealm& realm);
  // 在原控制对象上更换注册句柄，失败时放弃这次监听。
  int watch_restart();
  // 依据对象名判断是否需要注销，完成后清空该标记。
  void watch_stop();
};

} // namespace rgw::rados
