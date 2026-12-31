// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "realm_watcher.h"

#include "common/errno.h"
#include "include/ceph_assert.h"

#include "rgw_tools.h"
#include "rgw_zone.h"

#include "impl.h"
#include "store.h"

#define dout_subsys ceph_subsys_rgw

#undef dout_prefix
#define dout_prefix (*_dout << "rgw realm watcher: ")


namespace rgw::rados {

// 创建监听器时尝试订阅当前领域的控制对象。
RadosRealmWatcher::RadosRealmWatcher(const DoutPrefixProvider* dpp, CephContext* cct,
                                     librados::Rados& rados, const RGWRealm& realm)
  : cct(cct)
{
  // no default realm, nothing to watch
  // 未选定领域时保留空对象名，网关跳过动态重配置。
  if (realm.get_id().empty()) {
    ldpp_dout(dpp, 4) << "No realm, disabling dynamic reconfiguration." << dendl;
    return;
  }

  // establish the watch on RGWRealm
  // 复用配置存储已初始化的客户端建立监听。
  int r = watch_start(dpp, rados, realm);
  // 注册失败只记录并退出构造函数，工厂仍会返回实例。
  if (r < 0) {
    ldpp_dout(dpp, -1) << "Failed to establish a watch on RGWRealm, "
        "disabling dynamic reconfiguration." << dendl;
    return;
  }
}

// 析构时通过统一停止路径释放已建立的监听。
RadosRealmWatcher::~RadosRealmWatcher()
{
  // 未启动或重连失败后无需再次关闭池上下文。
  watch_stop();
}

// 校验监听身份并应答本次通知，再逐项消费同一缓冲区内的事件。
void RadosRealmWatcher::handle_notify(uint64_t notify_id, uint64_t cookie,
                                      uint64_t notifier_id, bufferlist& bl)
{
  // 旧注册的迟到回调不能以当前监听的身份应答或分派。
  if (cookie != watch_handle)
    return;

  // send an empty notify ack
  bufferlist reply;
  // 用通知编号和注册句柄发送空应答，此时尚未解码，更未完成推送或重载。
  pool_ctx.notify_ack(watch_oid, notify_id, cookie, reply);

  try {
    // 整批事件共用一个读位置，观察者也会推进它。
    auto p = bl.cbegin();
    // 只要还有未消费的字节就继续解析下一个事件头。
    while (!p.end()) {
      RGWRealmNotify notify;
      // 先取事件类型，后续载荷的长度由对应观察者解码确定。
      decode(notify, p);
      // 基类按类型保存观察者引用，回调期间不接管其所有权。
      auto watcher = watchers.find(notify);
      // 缺少处理者就无法可靠跳过载荷，本批剩余事件也停止分派。
      if (watcher == watchers.end()) {
        lderr(cct) << "Failed to find a watcher for notify type "
            << static_cast<int>(notify) << dendl;
        break;
      }
      // 推送处理者消费阶段正文后，下一轮才能读到随后的重载标记。
      watcher->second.handle_notify(notify, p);
    }
  } catch (const buffer::error &e) {
    // 解码异常终止本批处理，先前发出的应答和已分派的事件不会撤回。
    lderr(cct) << "Failed to decode realm notifications." << dendl;
  }
}

// 连接出错时按回调句柄判断是否需要恢复订阅。
void RadosRealmWatcher::handle_error(uint64_t cookie, int err)
{
  lderr(cct) << "RadosRealmWatcher::handle_error oid=" << watch_oid << " err=" << err << dendl;
  // 忽略已被替换的监听发来的错误，避免撤销新的注册。
  if (cookie != watch_handle)
    return;

  // 这里只尝试恢复一次，失败由重注册路径记录并清理。
  watch_restart();
}

// 在领域所在池注册控制对象回调，成功后保留重连所需的对象名。
int RadosRealmWatcher::watch_start(const DoutPrefixProvider* dpp,
                                   librados::Rados& rados,
                                   const RGWRealm& realm)
{
  // The Rados client should have been initialized by the ConfigStore
  // open an IoCtx for the realm's pool
  // 从领域的池配置取得目标，后续应答也必须发往这个池。
  rgw_pool pool(realm.get_pool(cct));
  // 将池上下文保存在实例中供异步回调使用。
  int r = rgw_init_ioctx(dpp, &rados, pool, pool_ctx);
  // 打开池失败时尚未发起监听。
  if (r < 0) {
    ldpp_dout(dpp, -1) << "Failed to open pool " << pool
        << " with " << cpp_strerror(-r) << dendl;
    // 此处关闭的是传入的客户端，调用方收到原始开池错误。
    rados.shutdown();
    return r;
  }

  // register a watch on the realm's control object
  // 订阅发送方执行 notify 的控制对象，领域正文的普通写入不会走此回调。
  auto oid = realm.get_control_oid();
  // 将当前实例交给 librados 接收回调，由它回填用于注销的句柄。
  r = pool_ctx.watch2(oid, &watch_handle, this);
  // 注册失败时已打开池，需要额外清理。
  if (r < 0) {
    ldpp_dout(dpp, -1) << "Failed to watch " << oid
        << " with " << cpp_strerror(-r) << dendl;
    // 先关闭本实例的池上下文，再关闭传入的客户端。
    pool_ctx.close();
    rados.shutdown();
    return r;
  }

  ldpp_dout(dpp, 10) << "Watching " << oid << dendl;
  // 仅成功路径留下非空对象名，供应答、重连和析构使用。
  std::swap(watch_oid, oid);
  return 0;
}

// 断连后在原对象上重新订阅，这段路径没有补读遗漏通知的步骤。
int RadosRealmWatcher::watch_restart()
{
  // 只有初次注册留下了目标对象名才能重建监听。
  ceph_assert(!watch_oid.empty());
  // 先用旧句柄注销，随后才让 watch2 写入新的句柄。
  int r = pool_ctx.unwatch2(watch_handle);
  // 注销失败只记日志，仍尝试恢复接收。
  if (r < 0) {
    lderr(cct) << "Failed to unwatch on " << watch_oid
        << " with " << cpp_strerror(-r) << dendl;
  }
  // 复用原池上下文和控制对象，继续由当前实例处理通知。
  r = pool_ctx.watch2(watch_oid, &watch_handle, this);
  // 重新注册失败后不再保留可供停止路径操作的监听。
  if (r < 0) {
    lderr(cct) << "Failed to restart watch on " << watch_oid
        << " with " << cpp_strerror(-r) << dendl;
    // 释放池上下文并清空对象名，句柄数值本身不作为启用标记。
    pool_ctx.close();
    watch_oid.clear();
  }
  return r;
}

// 停止时只清理仍保有监听目标的实例。
void RadosRealmWatcher::watch_stop()
{
  // 空对象名覆盖未启用、启动失败及重连失败的情况。
  if (!watch_oid.empty()) {
    // 忽略注销返回值，即使注销失败也继续关闭上下文。
    pool_ctx.unwatch2(watch_handle);
    pool_ctx.close();
    // 清除停止条件，避免重复注销同一监听。
    watch_oid.clear();
  }
}

// 为网关创建由调用方独占持有的领域监听器。
auto RadosConfigStore::create_realm_watcher(const DoutPrefixProvider* dpp,
                                            optional_yield y,
                                            const RGWRealm& realm)
  -> std::unique_ptr<RGWRealmWatcher>
{
  // 直接用配置存储的客户端构造，返回非空指针不保证订阅已生效。
  return std::make_unique<RadosRealmWatcher>(dpp, dpp->get_cct(), impl->rados, realm);
}

} // namespace rgw::rados
