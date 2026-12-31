// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_PLUGIN_TYPES_H
#define CEPH_LIBRBD_PLUGIN_TYPES_H

#include "include/common_fwd.h"
#include "include/Context.h"
#include "common/PluginRegistry.h"
#include "librbd/cache/ImageWriteback.h"

namespace librbd {
namespace plugin {

// 注册表为各插件提供与当前镜像类型匹配的调用接口。
template <typename> struct Api;

// 每个钩子实例服务于一个镜像，注册表按事件分发并汇总各自的完成回调。
struct HookPoints {
  // 允许钩子列表通过基类指针释放插件专属状态。
  virtual ~HookPoints() {
  }
  // 取得镜像独占锁后启动依赖锁所有权的工作，完成前获取流程仍需等待。
  virtual void acquired_exclusive_lock(Context* on_finish) = 0;
  // 正常释锁前和获取后初始化失败的回退路径都可调用此钩子。
  virtual void prerelease_exclusive_lock(Context* on_finish) = 0;
  // 丢弃镜像级插件状态时，未实现清理的插件无需额外操作。
  virtual void discard(Context* on_finish) {
    // 即使无事可做也须交还子回调，否则注册表无法结束汇总。
    on_finish->complete(0);
  }
};

// 镜像注册表独占列表中的钩子，按登记顺序发起调用，完成顺序由各插件决定。
typedef std::list<std::unique_ptr<HookPoints>> PluginHookPoints;

// 动态加载的 librbd 插件通过此接口为每个打开的镜像安装所需功能。
template <typename ImageCtxT>
struct Interface : public ceph::Plugin {
  // 将加载时取得的公共上下文交给通用插件基类保存。
  Interface(CephContext* cct) : Plugin(cct) {
  }

  // 经插件接口销毁实例时一并执行具体插件的析构。
  virtual ~Interface() {
  }

  // 初始化时借用镜像接口与回写通道，可将钩子移入列表，并须向注册表回报一次结果。
  virtual void init(ImageCtxT* image_ctx, Api<ImageCtxT>& api,
		    librbd::cache::ImageWritebackInterface& image_writeback,
                    PluginHookPoints& hook_points_list, Context* on_finish) = 0;
};

} // namespace plugin
} // namespace librbd

#endif // CEPH_LIBRBD_PLUGIN_TYPES_H
