// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/plugin/ParentCache.h"
#include "ceph_ver.h"
#include "common/dout.h"
#include "common/errno.h"
#include "common/PluginRegistry.h"
#include "librbd/ImageCtx.h"
#include "librbd/cache/ParentCacheObjectDispatch.h"

extern "C" {

// 加载器在注册前用此版本串核对插件与宿主是否一致。
const char *__ceph_plugin_version() {
  return CEPH_GIT_NICE_VER;
}

// 动态加载时按加载器给出的类型和名称登记父缓存插件。
int __ceph_plugin_init(CephContext *cct, const std::string& type,
                       const std::string& name) {
  // 取出当前 CephContext 共享的插件注册表。
  auto plugin_registry = cct->get_plugin_registry();
  // 加载器持注册表锁插入实例，同类型重名时将 -EEXIST 返回给加载器。
  return plugin_registry->add(
    type, name, new librbd::plugin::ParentCache<librbd::ImageCtx>(cct));
}

} // extern "C"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::plugin::ParentCache: " \
                           << this << " " << __func__ << ": "

namespace librbd {
namespace plugin {

// 打开镜像时直接接入对象分发器，无需登记独占锁钩子或使用镜像回写接口。
template <typename I>
void ParentCache<I>::init(I* image_ctx, Api<I>& api,
                          cache::ImageWritebackInterface& image_writeback,
                          PluginHookPoints& hook_points_list,
                          Context* on_finish) {
  // 读取当前镜像生效的父缓存开关。
  bool parent_cache_enabled = image_ctx->config.template get_val<bool>(
    "rbd_parent_cache_enabled");
  // child 指向引用本镜像的子镜像，缺少该引用、未启用缓存或数据池上下文无效时跳过。
  if (image_ctx->child == nullptr || !parent_cache_enabled ||
      !image_ctx->data_ctx.is_valid()) {
    // 跳过可选缓存也要完成注册表分配的子回调，让镜像继续打开。
    on_finish->complete(0);
    return;
  }

  auto cct = image_ctx->cct;
  ldout(cct, 5) << dendl;

  // 为这一个父镜像创建缓存客户端所在的对象层，保留向更上一级读的接口。
  auto parent_cache = cache::ParentCacheObjectDispatch<I>::create(
    image_ctx, api);
  // 先捕获原回调和新层指针，再用包装回调接收初始化结果。
  on_finish = new LambdaContext([this, on_finish, parent_cache](int r) {
      // 对象层复查父级身份失败会在注册前返回负值。
      if (r < 0) {
        // the object dispatcher will handle cleanup if successfully initialized
        // 回收尚未移交的层及其客户端，成功注册的层留给对象分发器销毁。
        delete parent_cache;
      }

      // 清理完失败分支的资源后才能通知注册表，成功也从这里汇合。
      handle_init_parent_cache(r, on_finish);
    });
  // 对象层先注册再发起会话连接，连接或客户端注册失败仍会以零结束初始化。
  parent_cache->init(on_finish);
}

// 区分对象层初始化失败与已安装但会话暂不可用两种结果。
template <typename I>
void ParentCache<I>::handle_init_parent_cache(int r, Context* on_finish) {
  ldout(cct, 5) << "r=" << r << dendl;

  // 负值表示安装失败，需要让镜像打开流程看到该错误。
  if (r < 0) {
    lderr(cct) << "Failed to initialize parent cache object dispatch layer: "
               << cpp_strerror(r) << dendl;
    // 原样回传错误并退出，避免再次完成同一个子回调。
    on_finish->complete(r);
    return;
  }

  // 成功仅表示此层已安装，会话不可用时读路径会尝试重连并下送当前请求。
  on_finish->complete(0);
}

} // namespace plugin
} // namespace librbd

// 为加载入口使用的镜像类型生成父缓存插件实现。
template class librbd::plugin::ParentCache<librbd::ImageCtx>;
