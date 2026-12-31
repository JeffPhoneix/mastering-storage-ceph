// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_PLUGIN_PARENT_CACHE_H
#define CEPH_LIBRBD_PLUGIN_PARENT_CACHE_H

#include "librbd/plugin/Types.h"
#include "include/Context.h"

namespace librbd {

struct ImageCtx;

namespace plugin {

// 当镜像以父级身份打开时，为它安装对象读缓存层。
template <typename ImageCtxT>
class ParentCache : public Interface<ImageCtxT> {
public:
  // 插件实例仅保存公共上下文，各镜像的缓存会话由各自的分发层管理。
  ParentCache(CephContext* cct) : Interface<ImageCtxT>(cct) {
  }

  // 不符合启用条件时直接回报成功，符合时等待对象层初始化回调。
  void init(ImageCtxT* image_ctx, Api<ImageCtxT>& api,
            cache::ImageWritebackInterface& image_writeback,
            PluginHookPoints& hook_points_list,
            Context* on_finish) override;

private:
  // 将对象层的初始化结果交还给镜像插件注册表。
  void handle_init_parent_cache(int r, Context* on_finish);
  // 引入基类的公共上下文，供异步回调在初始化返回后记录错误。
  using ceph::Plugin::cct;

};

} // namespace plugin
} // namespace librbd

// 镜像插件的具体实例由 ParentCache.cc 提供。
extern template class librbd::plugin::ParentCache<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_PLUGIN_PARENT_CACHE_H
