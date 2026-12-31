// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/cache/pwl/InitRequest.h"
#include "librbd/io/ImageDispatcher.h"
#include "librbd/Utils.h"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/asio/ContextWQ.h"

#include "librbd/cache/pwl/ImageCacheState.h"
#include "librbd/cache/WriteLogImageDispatch.h"
#include "librbd/cache/ImageWriteback.h"
#ifdef WITH_RBD_SSD_CACHE
#include "librbd/cache/pwl/ssd/WriteLog.h"
#endif

#include "librbd/cache/Utils.h"
#include "librbd/ImageCtx.h"
#include "librbd/plugin/Api.h"

#define dout_subsys ceph_subsys_rbd_pwl
#undef dout_prefix
#define dout_prefix *_dout << "librbd::cache::pwl:InitRequest " \
                           << this << " " << __func__ << ": "

namespace librbd {
namespace cache {
namespace pwl {

using librbd::util::create_async_context_callback;
using librbd::util::create_context_callback;

// 独占锁获取钩子通过工厂分配跨回调存活的初始化请求。
template <typename I>
InitRequest<I>* InitRequest<I>::create(
    I &image_ctx,
    cache::ImageWritebackInterface& image_writeback,
    plugin::Api<I>& plugin_api,
    Context *on_finish) {
  return new InitRequest(image_ctx, image_writeback, plugin_api, on_finish);
}

// 保存镜像提供的接口，把最终通知转交镜像工作队列。
template <typename I>
InitRequest<I>::InitRequest(
    I &image_ctx,
    cache::ImageWritebackInterface& image_writeback,
    plugin::Api<I>& plugin_api,
    Context *on_finish)
  : m_image_ctx(image_ctx),
    m_image_writeback(image_writeback),
    m_plugin_api(plugin_api),
    m_on_finish(create_async_context_callback(image_ctx, on_finish)),
    m_error_result(0) {
}

// 启动时先判定已有缓存是否允许在本机打开。
template <typename I>
void InitRequest<I>::send() {
  get_image_cache_state();
}

// 根据镜像状态选择日志实现，并在交给后端前处理所有早退路径。
template <typename I>
void InitRequest<I>::get_image_cache_state() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << dendl;

  int r;
  // 工厂同时返回可选状态和错误码，空指针也可能表示无需缓存。
  auto cache_state = ImageCacheState<I>::create_image_cache_state(
    &m_image_ctx, m_plugin_api, r);

  // 禁用且无脏缓存时以零结束，配置冲突或解析失败则保留负值。
  if (r < 0 || !cache_state) {
    save_result(r);
    // 此处尚未创建日志，直接通知钩子并释放请求。
    finish();
    return;
  // 其他主机仍持有缓存时即使记录为干净也拒绝接管。
  } else if (!cache_state->is_valid()) {
    // 状态尚未转移给日志，早退前由请求回收。
    delete cache_state;
    cache_state = nullptr;
    lderr(cct) << "failed to get image cache state: " << cpp_strerror(r)
               << dendl;
    // 主机校验只返回布尔值，此处将失败转换为找不到可用缓存。
    save_result(-ENOENT);
    finish();
    return;
  }

  // 有旧文件时沿用记录的模式，只有编入 SSD 支持才有对应构造分支。
  auto mode = cache_state->get_image_cache_mode();
  switch (mode) {
    #ifdef WITH_RBD_SSD_CACHE
    case cache::IMAGE_CACHE_TYPE_SSD:
      m_image_cache =
        new librbd::cache::pwl::ssd::WriteLog<I>(m_image_ctx,
                                                 cache_state,
                                                 m_image_writeback,
                                                 m_plugin_api);
      break;
    #endif
    // 旧日志仍可标为 RWL，当前实现无法按该格式恢复。
    case cache::IMAGE_CACHE_TYPE_RWL:
      // the PMEM backend is gone, but an image shut down uncleanly still
      // records this mode, and its cache cannot be read back
      lderr(m_image_ctx.cct) << "image has a PMEM (rwl) write log cache, which "
                             << "is no longer supported. To discard it, run "
                             << "'rbd persistent-cache invalidate' from a "
                             << "client configured with "
                             << "rbd_persistent_cache_mode=ssd and "
                             << "rbd_plugins=pwl_cache." << dendl;
      // 释放内存中的描述，保留原有缓存文件和镜像记录。
      delete cache_state;
      cache_state = nullptr;
      save_result(-EOPNOTSUPP);
      finish();
      return;
    // 未识别的模式没有可初始化的后端，按缺少缓存返回。
    default:
      delete cache_state;
      cache_state = nullptr;
      save_result(-ENOENT);
      finish();
      return;
  }

  // 后端已接管状态对象，接下来打开本地日志池。
  init_image_cache();
}

// 将日志初始化结果异步送回请求，避免在池初始化的锁内继续执行。
template <typename I>
void InitRequest<I>::init_image_cache() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << dendl;

  using klass = InitRequest<I>;
  // 回调绑定本请求，完成前必须保留请求和缓存。
  Context *ctx = create_async_context_callback(m_image_ctx,
    create_context_callback<klass, &klass::handle_init_image_cache>(this));
  // 等待池就绪及首次状态写入，不能在提交时就注册分发层。
  m_image_cache->init(ctx);
}

// 检查初次打开结果，失败时尚未注册任何分发接口。
template <typename I>
void InitRequest<I>::handle_init_image_cache(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << dendl;

  // 打开失败或首次状态写入失败都走直接销毁路径。
  if (r < 0) {
    lderr(cct) << "failed to init image cache: " << cpp_strerror(r)
               << dendl;
    // 日志析构会一并释放构造时接管的缓存状态。
    delete m_image_cache;
    m_image_cache = nullptr;
    // 把初始化错误原样交给独占锁钩子。
    save_result(r);
    finish();
    return;
  }
  // 本地日志准备好后再标记镜像可能依赖该缓存。
  set_feature_bit();
}

// 同步更新镜像头，再将返回码交给置位回调。
template <typename I>
void InitRequest<I>::set_feature_bit() {
  CephContext *cct = m_image_ctx.cct;

  // 目标值保留其他位，掩码将写入范围限制为脏缓存位。
  uint64_t new_features = m_image_ctx.features | RBD_FEATURE_DIRTY_CACHE;
  uint64_t features_mask = RBD_FEATURE_DIRTY_CACHE;
  ldout(cct, 10) << "old_features=" << m_image_ctx.features
                 << ", new_features=" << new_features
                 << ", features_mask=" << features_mask
                 << dendl;

  // 对元数据池中的镜像头执行特性修改。
  int r = librbd::cls_client::set_features(&m_image_ctx.md_ctx,
                                           m_image_ctx.header_oid,
                                           new_features, features_mask);
  // 即使头对象更新失败，本地特性副本也会先置位。
  m_image_ctx.features |= RBD_FEATURE_DIRTY_CACHE;
  using klass = InitRequest<I>;
  Context *ctx = create_context_callback<klass, &klass::handle_set_feature_bit>(
    this);
  // 直接触发后续处理，此后请求可能已经销毁。
  ctx->complete(r);
}

// 置位结果决定是否启动关闭，需留意失败路径仍会继续注册。
template <typename I>
void InitRequest<I>::handle_set_feature_bit(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << "r=" << r << dendl;

  // 先保存置位错误，关闭结果不会替换它。
  if (r < 0) {
    lderr(cct) << "failed to set feature bit: " << cpp_strerror(r)
               << dendl;
    save_result(r);

    // 此调用后没有返回，关闭回调和下方代码都能进入 finish。
    shutdown_image_cache();
  }

  // Register PWL dispatch
  // 适配器保存同一日志指针，正常路径由它接管后续镜像请求。
  auto image_dispatch = new cache::WriteLogImageDispatch<I>(
    &m_image_ctx, m_image_cache, m_plugin_api);

  // 注册到镜像分发器后，符合条件的读写由 PWL 接收。
  m_image_ctx.io_image_dispatcher->register_dispatch(image_dispatch);

  // 回传已保存的结果并自毁，失败分支仍有关闭回调引用本请求。
  finish();
}

// 为置位失败的日志安排异步关闭。
template <typename I>
void InitRequest<I>::shutdown_image_cache() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << dendl;

  using klass = InitRequest<I>;
  // 将当前请求作为关闭完成回调的接收者。
  Context *ctx = create_context_callback<
    klass, &klass::handle_shutdown_image_cache>(this);
  // 后端先排空写入，再通过回调移交清理工作。
  m_image_cache->shut_down(ctx);
}

// 关闭失败仅记录，仍按原置位错误收尾。
template <typename I>
void InitRequest<I>::handle_shutdown_image_cache(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << dendl;

  // 关闭错误不覆盖初始化失败的根因。
  if (r < 0) {
    lderr(cct) << "failed to close image cache: " << cpp_strerror(r)
               << dendl;
  }
  // 释放已关闭的日志，随后结束持有它的初始化请求。
  delete m_image_cache;
  m_image_cache = nullptr;

  // 此路径同样要求请求尚未被注册路径释放。
  finish();
}

// 将首次错误或成功交给异步包装，再释放请求本身。
template <typename I>
void InitRequest<I>::finish() {
  m_on_finish->complete(m_error_result);
  // 所有绑定此对象的回调都必须在自毁前结束。
  delete this;
}

} // namespace pwl
} // namespace cache
} // namespace librbd

template class librbd::cache::pwl::InitRequest<librbd::ImageCtx>;
