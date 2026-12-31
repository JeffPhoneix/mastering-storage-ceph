// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "ceph_ver.h"
#include "common/dout.h"
#include "common/errno.h"
#include "common/PluginRegistry.h"
#include "librbd/ImageCtx.h"
#include "librbd/cache/WriteLogImageDispatch.h"
#include "librbd/cache/ImageWriteback.h"
#include "librbd/cache/Utils.h"
#include "librbd/cache/pwl/DiscardRequest.h"
#include "librbd/cache/pwl/InitRequest.h"
#include "librbd/io/ImageDispatcherInterface.h"
#include "librbd/plugin/WriteLogImageCache.h"

extern "C" {

// 加载器比较此版本串与宿主版本，拒绝不匹配的插件。
const char *__ceph_plugin_version() {
  return CEPH_GIT_NICE_VER;
}

// 在加载阶段登记写日志插件，具体镜像的钩子随后才创建。
int __ceph_plugin_init(CephContext *cct, const std::string& type,
                       const std::string& name) {
  // 取得加载器所在上下文的公共注册表。
  auto plugin_registry = cct->get_plugin_registry();
  // 在加载器持有注册表锁时按类型和名称登记，重复注册的错误直接返回。
  return plugin_registry->add(
    type, name, new librbd::plugin::WriteLogImageCache<librbd::ImageCtx>(cct));
}

} // extern "C"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::plugin::WriteLogImageCache: " \
                           << this << " " << __func__ << ": "

namespace librbd {
namespace plugin {

// 镜像打开阶段仅决定是否订阅缓存所需的事件。
template <typename I>
void WriteLogImageCache<I>::init(I* image_ctx, Api<I>& api,
                                 cache::ImageWritebackInterface& image_writeback,
                                 PluginHookPoints& hook_points_list,
                                 Context* on_finish) {
  // 构建支持持久缓存且镜像缓存模式未设为 disabled 时才启用。
  bool pwl_enabled = librbd::cache::util::is_pwl_enabled(*image_ctx);
  // 未启用或缺少有效的数据池上下文时，不向该镜像追加钩子。
  if (!pwl_enabled || !image_ctx->data_ctx.is_valid()) {
    // 将跳过结果计作插件初始化成功，避免可选缓存阻止打开。
    on_finish->complete(0);
    return;
  }

  auto cct = image_ctx->cct;
  ldout(cct, 5) << dendl;

  // 将本镜像、回写通道和插件接口绑定在同一个钩子实例中。
  auto hook_points = std::make_unique<WriteLogImageCache::HookPoints>(
      image_ctx, image_writeback, api);
  // 移交唯一所有权，注册表在后续锁事件中遍历这些实例。
  hook_points_list.emplace_back(std::move(hook_points));
  
  // 此时只完成钩子登记，缓存文件和镜像分发层尚未由此流程初始化。
  on_finish->complete(0);
}

// 缓存退出由释锁钩子驱动，公共插件析构时无需逐镜像关闭。
template <typename I>
WriteLogImageCache<I>::~WriteLogImageCache() {
}

// 保存借用的镜像和接口，供同一镜像多次取得和释放独占锁时复用。
template <typename I>
WriteLogImageCache<I>::HookPoints::HookPoints(
    I* image_ctx, cache::ImageWritebackInterface& image_writeback,
    plugin::Api<I>& plugin_api)
  : m_image_ctx(image_ctx), m_image_writeback(image_writeback),
    m_plugin_api(plugin_api)
{
}

// 钩子只引用外部资源，随镜像的钩子列表销毁即可。
template <typename I>
WriteLogImageCache<I>::HookPoints::~HookPoints() {
}

// 取得独占锁后才根据镜像特性和已有持久状态决定是否创建写日志缓存。
template <typename I>
void WriteLogImageCache<I>::HookPoints::acquired_exclusive_lock(
    Context* on_finish) {
  // 让初始化请求接管子回调，失败时获取锁流程可通过释锁钩子回退。
  cache::pwl::InitRequest<I> *req = cache::pwl::InitRequest<I>::create(
    *m_image_ctx, m_image_writeback, m_plugin_api, on_finish);
  // 从读取缓存状态开始执行，由请求在结束时回报结果并自行释放。
  req->send();
}

// 正常释锁或获取锁后的插件初始化失败时，都要撤下本镜像的回写层。
template <typename I>
void WriteLogImageCache<I>::HookPoints::prerelease_exclusive_lock(
    Context* on_finish) {
  // 分发器持写锁摘除该层以阻止新调用，解锁后等待已进入该层的分发调用返回再关闭。
  // 若该层从未安装则直接回报成功，否则销毁该层后再传回关闭结果。
  m_image_ctx->io_image_dispatcher->shut_down_dispatch(
    io::IMAGE_DISPATCH_LAYER_WRITEBACK_CACHE, on_finish);
}

// 镜像缓存失效流程发现未持有独占锁且仍有脏缓存标志时，可要求清除持久状态。
template <typename I>
void WriteLogImageCache<I>::HookPoints::discard(
    Context* on_finish) {
  // 丢弃请求通过镜像接口清理状态，无需向数据区提交分段丢弃。
  cache::pwl::DiscardRequest<I> *req = cache::pwl::DiscardRequest<I>::create(
    *m_image_ctx, m_plugin_api, on_finish);
  // 请求按主机和路径检查本地文件，删除文件失败仍继续清理，删除元数据失败则回报错误并保留脏标志。
  req->send();
}

} // namespace plugin
} // namespace librbd

// 为动态加载入口生成实际镜像类型的写日志插件实现。
template class librbd::plugin::WriteLogImageCache<librbd::ImageCtx>;
