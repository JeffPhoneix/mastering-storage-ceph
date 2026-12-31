// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_PLUGIN_WRITELOG_IMAGE_CACHE_H
#define CEPH_LIBRBD_PLUGIN_WRITELOG_IMAGE_CACHE_H

#include "librbd/plugin/Types.h"
#include "include/Context.h"

namespace librbd {

struct ImageCtx;

namespace plugin {

// 将持久写日志缓存的启停与镜像独占锁的持有周期关联。
template <typename ImageCtxT>
class WriteLogImageCache : public Interface<ImageCtxT> {
public:
  // 公共插件只接收加载上下文，镜像相关依赖在初始化时传入。
  WriteLogImageCache(CephContext* cct) : Interface<ImageCtxT>(cct) {
  }

  // 卸载插件时由基类接口调用，镜像缓存另由分发层关闭。
  ~WriteLogImageCache() override;

  // 启用且数据池可用时向当前镜像的钩子列表移交一个实例。
  void init(ImageCtxT* image_ctx, Api<ImageCtxT>& api,
            cache::ImageWritebackInterface& image_writeback,
            PluginHookPoints& hook_points_list,
            Context* on_finish) override;

  // 每个启用缓存的镜像分别保存获取锁、释放锁和丢弃状态所需的依赖。
  class HookPoints : public plugin::HookPoints {
  public:
    // 借用注册表提供的接口，供后续锁事件发起缓存请求。
    HookPoints(ImageCtxT* image_ctx,
	       cache::ImageWritebackInterface& image_writeback,
	       plugin::Api<ImageCtxT>& plugin_api);
    // 销毁钩子不会释放借用的镜像或注册表资源。
    ~HookPoints() override;

    // 持有独占锁后检查持久状态并尝试接入镜像回写缓存层。
    void acquired_exclusive_lock(Context* on_finish) override;
    // 释放独占锁前等待回写缓存层退出，未安装该层时也可完成。
    void prerelease_exclusive_lock(Context* on_finish) override;
    // 清除持久缓存状态，操作范围是整个镜像。
    void discard(Context* on_finish) override;

  private:
    // 定位本次锁事件所属的镜像及其分发器。
    ImageCtxT* m_image_ctx;
    // 缓存回写从回写层之后继续分发，避免再次进入同一缓存。
    cache::ImageWritebackInterface& m_image_writeback;
    // 供初始化和丢弃请求查询镜像特性、维护缓存元数据。
    plugin::Api<ImageCtxT>& m_plugin_api;
  };

};

} // namespace plugin
} // namespace librbd

// 具体镜像类型的插件实现由 WriteLogImageCache.cc 实例化。
extern template class librbd::plugin::WriteLogImageCache<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_PLUGIN_WRITELOG_IMAGE_CACHE_H
