// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/cache/pwl/ShutdownRequest.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/Operations.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/cache/Types.h"

#include "librbd/cache/pwl/AbstractWriteLog.h"
#include "librbd/plugin/Api.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd_pwl
#undef dout_prefix
#define dout_prefix *_dout << "librbd::cache::pwl:ShutdownRequest: " \
                           << this << " " << __func__ << ": "

namespace librbd {
namespace cache {
namespace pwl {

using librbd::util::create_async_context_callback;
using librbd::util::create_context_callback;

// 分派层通过工厂创建一次性请求，启动后由它自己管理寿命。
template <typename I>
ShutdownRequest<I>* ShutdownRequest<I>::create(
    I &image_ctx,
    AbstractWriteLog<I> *image_cache,
    plugin::Api<I>& plugin_api,
    Context *on_finish) {
  // 返回尚未启动的状态机，最终由统一收尾路径释放。
  return new ShutdownRequest(image_ctx, image_cache, plugin_api, on_finish);
}

// 用镜像工作队列包装最终通知，将上层回调与当前执行栈分开。
template <typename I>
ShutdownRequest<I>::ShutdownRequest(
    I &image_ctx,
    AbstractWriteLog<I> *image_cache,
    plugin::Api<I>& plugin_api,
    Context *on_finish)
  : m_image_ctx(image_ctx),
    m_image_cache(image_cache),
    m_plugin_api(plugin_api),
    // 外层分派对象收到异步通知后会清掉自己的缓存指针。
    m_on_finish(create_async_context_callback(image_ctx, on_finish)),
    m_error_result(0) {
}

// 启动关闭流程，后续由各阶段的完成回调推进。
template <typename I>
void ShutdownRequest<I>::send() {
  // 必须先等待写日志停机才能修改镜像缓存标记。
  send_shutdown_image_cache();
}

// 若存在缓存实例，先让其处理在途操作并完成内部刷新。
template <typename I>
void ShutdownRequest<I>::send_shutdown_image_cache() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << dendl;

  // 空指针直接按初始成功状态结束，也跳过镜像元数据变更。
  if (m_image_cache == nullptr) {
    // 收尾会销毁当前对象，必须立即返回。
    finish();
    return;
  }

  using klass = ShutdownRequest<I>;
  // 绑定停机结果处理函数，保持请求直至缓存发出完成通知。
  Context *ctx = create_context_callback<klass, &klass::handle_shutdown_image_cache>(
    this);

  // 将回调交给写日志，调用返回并不表示缓存已关闭。
  m_image_cache->shut_down(ctx);
}

// 根据停机结果决定是否可以销毁缓存及更新镜像头。
template <typename I>
void ShutdownRequest<I>::handle_shutdown_image_cache(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << dendl;

  // 停机失败时本请求不删除缓存，也不清除脏缓存标志。
  if (r < 0) {
    lderr(cct) << "failed to shut down the image cache: " << cpp_strerror(r)
               << dendl;
    // 保存停机错误供最终异步通知使用。
    save_result(r);
    // 结束本次关闭，不在此处重试停机。
    finish();
    return;
  } else {
    // 仅在成功回调后释放缓存实例并清掉本地指针。
    delete m_image_cache;
    m_image_cache = nullptr;
  }
  // 缓存已销毁，进入镜像头更新阶段。
  send_remove_feature_bit();
}

// 通过特性掩码把镜像头的修改限定在脏缓存位。
template <typename I>
void ShutdownRequest<I>::send_remove_feature_bit() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << dendl;

  // 从当前内存特性集合构造清除该位后的值。
  uint64_t new_features = m_image_ctx.features & ~RBD_FEATURE_DIRTY_CACHE;
  // 掩码确保其他特性位不参与本次写入。
  uint64_t features_mask = RBD_FEATURE_DIRTY_CACHE;
  ldout(cct, 10) << "old_features=" << m_image_ctx.features
                 << ", new_features=" << new_features
                 << ", features_mask=" << features_mask
                 << dendl;

  // 同步更新镜像头对象，返回码留到下方统一处理。
  int r = librbd::cls_client::set_features(&m_image_ctx.md_ctx, m_image_ctx.header_oid,
                                           new_features, features_mask);
  // 即使镜像头写入失败也清除本地位，不能据此判断远端成功。
  m_image_ctx.features &= ~RBD_FEATURE_DIRTY_CACHE;
  using klass = ShutdownRequest<I>;
  // 将同步调用结果接入状态机的下一步。
  Context *ctx = create_context_callback<klass, &klass::handle_remove_feature_bit>(
    this);
  // 立即传入原返回码，处理函数可能在返回前销毁请求。
  ctx->complete(r);
}

// 仅在镜像头确认更新成功后删除缓存状态键。
template <typename I>
void ShutdownRequest<I>::handle_remove_feature_bit(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << dendl;

  // 失败时不再请求删除元数据，也不恢复已清掉的内存位。
  if (r < 0) {
    lderr(cct) << "failed to remove the feature bit: " << cpp_strerror(r)
               << dendl;
    // 保留镜像头返回的错误，交还关闭发起方。
    save_result(r);
    finish();
    return;
  }
  // 特性位已成功更新，继续清理独立存放的缓存状态。
  send_remove_image_cache_state();
}

// 在镜像所有权读锁保护下发起缓存元数据删除。
template <typename I>
void ShutdownRequest<I>::send_remove_image_cache_state() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << dendl;

  using klass = ShutdownRequest<I>;
  // 先登记完成处理函数，由插件返回删除结果。
  Context *ctx = create_context_callback<klass, &klass::handle_remove_image_cache_state>(
    this);
  // 共享锁只覆盖删除请求的发起，离开本函数时释放，无需持锁等待回调。
  std::shared_lock owner_lock{m_image_ctx.owner_lock};
  // 删除持久缓存状态键，前一步清除特性位并不会自动删除该键。
  m_plugin_api.execute_image_metadata_remove(&m_image_ctx, PERSISTENT_CACHE_STATE, ctx);
}

// 最后一步无论成败都要通知发起方。
template <typename I>
void ShutdownRequest<I>::handle_remove_image_cache_state(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << dendl;

  // 删除失败时前面的停机与清位已经完成，此处没有回滚。
  if (r < 0) {
    lderr(cct) << "failed to remove the image cache state: " << cpp_strerror(r)
               << dendl;
    // 将删除错误作为关闭结果保留下来。
    save_result(r);
  }
  // 成功与失败共用同一通知和释放路径。
  finish();
}

// 把关闭结果交给异步包装回调，然后结束状态机寿命。
template <typename I>
void ShutdownRequest<I>::finish() {
  // 排队通知上层，成功时传零，失败时传首个负值。
  m_on_finish->complete(m_error_result);
  // 后续回调不再需要当前请求，立即自销毁。
  delete this;
}

} // namespace pwl
} // namespace cache
} // namespace librbd

template class librbd::cache::pwl::ShutdownRequest<librbd::ImageCtx>;
