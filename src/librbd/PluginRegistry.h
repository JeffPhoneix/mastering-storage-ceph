// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

// 每个 ImageCtx 创建并销毁自己的 PluginRegistry，插件实现则从 CephContext 的注册表取得。
// init 按 rbd_plugins 列表启动初始化，已发出的初始化全部结束后才向打开请求报告结果。
// acquired_exclusive_lock 通知已登记的钩子准备持锁期间使用的资源，失败时由取锁请求发起清理。
// prerelease_exclusive_lock 供正常释锁和取锁后初始化失败两条路径等待插件清理持锁资源。
// discard 供镜像缓存失效流程清理插件缓存，接口没有指定数据区间的偏移和长度。
// 三种钩子通知各自汇总回调，on_finish 收到最先记下的负值，无错误或没有钩子时收到零。
// m_image_ctx 借用所属镜像，插件初始化和后续通知都使用该镜像的上下文。
// m_plugin_api 由注册表持有，向插件提供访问镜像的接口。
// m_image_writeback 绑定同一镜像，回写请求从写回缓存层之后继续分派，避免再次进入该层。
// m_plugins 在当前实现中未读写，实际加载名单取自 init 的参数。
// m_plugin_hook_points 独占插件登记的钩子，按成员逆序析构时先于钩子借用的两个接口释放。
#ifndef CEPH_LIBRBD_PLUGIN_REGISTRY_H
#define CEPH_LIBRBD_PLUGIN_REGISTRY_H

#include "librbd/plugin/Types.h"
#include <memory>
#include <string>
#include <list>

struct Context;

namespace librbd {

struct ImageCtx;

namespace cache {
class ImageWritebackInterface;
}

namespace plugin { template <typename> struct Api; }

template <typename ImageCtxT>
class PluginRegistry {
public:
  PluginRegistry(ImageCtxT* image_ctx);
  ~PluginRegistry();

  void init(const std::string& plugins, Context* on_finish);

  void acquired_exclusive_lock(Context* on_finish);
  void prerelease_exclusive_lock(Context* on_finish);
  void discard(Context* on_finish);

private:
  ImageCtxT* m_image_ctx;
  std::unique_ptr<plugin::Api<ImageCtxT>> m_plugin_api;
  std::unique_ptr<cache::ImageWritebackInterface> m_image_writeback;

  std::string m_plugins;

  plugin::PluginHookPoints m_plugin_hook_points;

};

} // namespace librbd

extern template class librbd::PluginRegistry<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_PLUGIN_REGISTRY_H
