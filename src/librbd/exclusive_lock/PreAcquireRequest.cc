// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/exclusive_lock/PreAcquireRequest.h"
#include "librbd/Utils.h"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageWatcher.h"
#include "librbd/ImageState.h"
#include "librbd/asio/ContextWQ.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::exclusive_lock::PreAcquireRequest: " \
                           << this << " " << __func__ << ": "

namespace librbd {
namespace exclusive_lock {

using util::create_async_context_callback;
using util::create_context_callback;
using util::create_rados_callback;

// 为锁管理器创建单次准备请求，由完成路径回收。
template <typename I>
PreAcquireRequest<I>* PreAcquireRequest<I>::create(I &image_ctx,
                                                   Context *on_finish) {
  return new PreAcquireRequest(image_ctx, on_finish);
}

// 将完成通知切回镜像工作队列，避免沿观察者的回调栈继续取锁。
template <typename I>
PreAcquireRequest<I>::PreAcquireRequest(I &image_ctx, Context *on_finish)
  : m_image_ctx(image_ctx),
    m_on_finish(create_async_context_callback(image_ctx, on_finish)),
    m_error_result(0) {
}

// 请求结束时无需撤销镜像准备状态，取锁结果路径负责配对。
template <typename I>
PreAcquireRequest<I>::~PreAcquireRequest() {
}

// 先等待镜像状态机允许执行锁动作。
template <typename I>
void PreAcquireRequest<I>::send() {
  // 启动后由就绪回调推进，调用者无需轮询。
  send_prepare_lock();
}

// 让本次取锁与镜像刷新、快照切换等状态动作排队执行。
template <typename I>
void PreAcquireRequest<I>::send_prepare_lock() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << dendl;

  // acquire the lock if the image is not busy performing other actions
  // 将状态机的就绪信号接到通知排空阶段。
  Context *ctx = create_context_callback<
    PreAcquireRequest<I>, &PreAcquireRequest<I>::handle_prepare_lock>(this);
  // 正常就绪后镜像停在准备锁状态，直到后续路径显式结束。
  m_image_ctx.state->prepare_lock(ctx);
}

// 就绪结果只用于记录，镜像已关闭返回的 -ESHUTDOWN 也不会在这里截断流程。
template <typename I>
void PreAcquireRequest<I>::handle_prepare_lock(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << "r=" << r << dendl;

  // 无论就绪结果如何，都等待观察者此前发出的通知。
  send_flush_notifies();
}

// 在尝试底层锁之前等待本端通知计数归零。
template <typename I>
void PreAcquireRequest<I>::send_flush_notifies() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << dendl;

  using klass = PreAcquireRequest<I>;
  // 为排空事件注册一次完成回调。
  Context *ctx = create_context_callback<klass, &klass::handle_flush_notifies>(
    this);
  // 没有待处理通知时观察者也会通过工作队列回调。
  m_image_ctx.image_watcher->flush(ctx);
}

// 核验通知队列已排空并结束取锁准备。
template <typename I>
void PreAcquireRequest<I>::handle_flush_notifies(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << dendl;

  // 排空回调固定返回零，各条通知自身的错误另行传递。
  ceph_assert(r == 0);
  // 此时仅具备继续申请底层锁的条件。
  finish();
}

// 将准备结果异步交给锁管理器并释放请求自身。
template <typename I>
void PreAcquireRequest<I>::finish() {
  // 当前路径未保存负值，完成回调以零入队。
  m_on_finish->complete(m_error_result);
  // 异步回调已接管后续工作，不再依赖本请求。
  delete this;
}

} // namespace exclusive_lock
} // namespace librbd

template class librbd::exclusive_lock::PreAcquireRequest<librbd::ImageCtx>;
