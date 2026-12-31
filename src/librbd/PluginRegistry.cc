// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/PluginRegistry.h"
#include "include/Context.h"
#include "common/dout.h"
#include "librbd/cache/ImageWriteback.h"
#include "librbd/ImageCtx.h"
#include "librbd/plugin/Api.h"
#include <boost/tokenizer.hpp>

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::PluginRegistry: " \
                           << this << " " << __func__ << ": "

namespace librbd {

// 在镜像构造时备好插件接口和绑定本镜像的回写入口，等打开请求读出配置后再加载插件。
template <typename I>
PluginRegistry<I>::PluginRegistry(I* image_ctx)
  : m_image_ctx(image_ctx), m_plugin_api(std::make_unique<plugin::Api<I>>()),
    m_image_writeback(std::make_unique<cache::ImageWriteback<I>>(*image_ctx)) {
}

// 镜像销毁注册表时由成员自动释放钩子和接口，持锁期间的缓存关闭另由预释放通知触发。
template <typename I>
PluginRegistry<I>::~PluginRegistry() {
}

// 打开请求根据汇总结果决定继续初始化镜像缓存，还是带着错误关闭镜像。
template <typename I>
void PluginRegistry<I>::init(const std::string& plugins, Context* on_finish) {
  auto cct = m_image_ctx->cct;
  // 同一 CephContext 可以复用已加载的插件实现，每个镜像仍需单独初始化。
  auto plugin_registry = cct->get_plugin_registry();

  // 汇总器在内部锁下维护未完成数和最先收到的负值，解锁后才调用打开请求的回调。
  auto gather_ctx = new C_Gather(cct, on_finish);

  // 按逗号拆分配置中的插件短名，识别引号和转义字符。
  boost::tokenizer<boost::escaped_list_separator<char>> tokenizer(plugins);
  // 依次发起初始化，不等上一项回调，也不对重复名称去重。
  for (auto token : tokenizer) {
    ldout(cct, 5) << "attempting to load plugin: " << token << dendl;

    // 查找前就记入一项，使加载失败也能与之前尚未结束的初始化一起汇总。
    auto ctx = gather_ctx->new_sub();

    // 公共注册表在锁内按类别和带前缀的名称查找，缺失时尝试加载，返回后再校验镜像插件接口。
    auto plugin = dynamic_cast<plugin::Interface<I>*>(
      plugin_registry->get_with_load("librbd", "librbd_" + token));
    // 查找未取得实例和实例不支持所需接口都会得到空指针。
    if (plugin == nullptr) {
      lderr(cct) << "failed to load plugin: " << token << dendl;
      // 没有插件接管此回调，由本轮直接报告接口不可用，保留汇总器此前记录的错误。
      ctx->complete(-ENOSYS);
      // 停止尝试后续名称，已经发出的初始化仍须收尾。
      break;
    }

    // 插件借用镜像接口，可把钩子移交给本镜像的列表，初始化结果通过子回调返回。
    // 即使插件同步回报失败，循环也会继续尝试下一个名称。
    plugin->init(
	m_image_ctx, *m_plugin_api, *m_image_writeback, m_plugin_hook_points, ctx);
  }

  // 登记结束才允许总回调触发，空列表或全部同步完成时立即收尾，否则由最后一个子项收尾。
  gather_ctx->activate();
}

// 独占锁已取得，取锁请求仍须等待插件完成持锁阶段的准备。
template <typename I>
void PluginRegistry<I>::acquired_exclusive_lock(Context* on_finish) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << dendl;

  // 本轮有错误时，PostAcquireRequest 会在所有钩子收尾后发起预释放通知。
  auto gather_ctx = new C_Gather(cct, on_finish);

  // 只遍历初始化时实际登记的钩子，加载成功的插件也可能没有登记。
  for (auto &hook : m_plugin_hook_points) {
    // 每个钩子单独占用一个完成名额，允许各插件按不同于调用的顺序返回。
    auto ctx = gather_ctx->new_sub();
    // 写日志缓存钩子在此启动初始化请求，满足条件后才向镜像分派器注册缓存层。
    hook->acquired_exclusive_lock(ctx);
  }
  // 此后未完成数归零即可通知取锁请求，没有钩子时直接报告成功。
  gather_ctx->activate();
}

// 正常释锁和取锁后插件准备失败都要通知钩子清理持锁资源。
template <typename I>
void PluginRegistry<I>::prerelease_exclusive_lock(Context* on_finish) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << dendl;

  // 正常释锁路径在 owner_lock 共享锁下发起通知，传入异步回调以免同步完成时就地推进释锁。
  auto gather_ctx = new C_Gather(cct, on_finish);

  // 取锁失败回退时同样遍历全部钩子，这里没有按各自的准备结果筛选。
  for (auto &hook : m_plugin_hook_points) {
    // 即使已有钩子报告错误，也要等其余钩子各自结束清理。
    auto ctx = gather_ctx->new_sub();
    // 写日志缓存把子回调交给镜像分派器，等待写回缓存层关闭。
    hook->prerelease_exclusive_lock(ctx);
  }
  // 正常释锁时汇总成功才继续使缓存失效，取锁失败回退时即使清理报错也继续关闭日志。
  gather_ctx->activate();
}

// 镜像缓存失效成功后，未持有独占锁且仍有脏缓存特性位时，调用方请求丢弃插件缓存。
template <typename I>
void PluginRegistry<I>::discard(Context* on_finish) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << dendl;

  // invalidate_cache 会等待这个总回调，将插件清理结果作为本次调用的返回值。
  auto gather_ctx = new C_Gather(cct, on_finish);

  // 本次通知面向整个镜像的插件缓存，不涉及按对象拆分数据区间。
  for (auto &hook : m_plugin_hook_points) {
    // 未覆盖 discard 的钩子会立即以零完成自己的子回调。
    auto ctx = gather_ctx->new_sub();
    // 写日志缓存通过 DiscardRequest 清理缓存状态和脏缓存特性位。
    hook->discard(ctx);
  }
  // 所有钩子都已收到通知，待最后一项结束后唤醒等待者，空列表也会完成。
  gather_ctx->activate();
}

} // namespace librbd

// 在此为实际镜像上下文生成头文件中声明的注册表实例。
template class librbd::PluginRegistry<librbd::ImageCtx>;
