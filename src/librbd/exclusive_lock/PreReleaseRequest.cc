// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/exclusive_lock/PreReleaseRequest.h"
#include "common/AsyncOpTracker.h"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/ImageState.h"
#include "librbd/ImageWatcher.h"
#include "librbd/Journal.h"
#include "librbd/ObjectMap.h"
#include "librbd/Utils.h"
#include "librbd/exclusive_lock/ImageDispatch.h"
#include "librbd/io/AioCompletion.h"
#include "librbd/io/ImageDispatchSpec.h"
#include "librbd/io/ImageDispatcherInterface.h"
#include "librbd/io/ObjectDispatcherInterface.h"
#include "librbd/io/Types.h"
#include "librbd/PluginRegistry.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::exclusive_lock::PreReleaseRequest: " \
                           << this << " " << __func__ << ": "

namespace librbd {
namespace exclusive_lock {

using util::create_async_context_callback;
using util::create_context_callback;

// 将当前独占锁的分派层、关闭标志和操作计数交给同一次释放准备。
template <typename I>
PreReleaseRequest<I>* PreReleaseRequest<I>::create(
    I &image_ctx, ImageDispatch<I>* image_dispatch, bool shutting_down,
    AsyncOpTracker &async_op_tracker, Context *on_finish) {
  return new PreReleaseRequest(image_ctx, image_dispatch, shutting_down,
                               async_op_tracker, on_finish);
}

// 借用锁管理器的资源，并让最终通知在镜像工作队列中执行。
template <typename I>
PreReleaseRequest<I>::PreReleaseRequest(I &image_ctx,
                                        ImageDispatch<I>* image_dispatch,
                                        bool shutting_down,
                                        AsyncOpTracker &async_op_tracker,
                                        Context *on_finish)
  : m_image_ctx(image_ctx), m_image_dispatch(image_dispatch),
    m_shutting_down(shutting_down), m_async_op_tracker(async_op_tracker),
    m_on_finish(create_async_context_callback(image_ctx, on_finish)) {
}

// 普通让锁无论成功还是提前失败都要结束镜像准备动作。
template <typename I>
PreReleaseRequest<I>::~PreReleaseRequest() {
  // 关闭路径未调用镜像的准备接口，因此跳过配对通知。
  if (!m_shutting_down) {
    // 唤醒被锁动作阻塞的镜像状态队列，未处于准备态时该调用无效。
    m_image_ctx.state->handle_prepare_lock_complete();
  }
}

// 从撤销镜像上的异步请求开始收回持锁资源。
template <typename I>
void PreReleaseRequest<I>::send() {
  // 等取消流程回调后再改变新 I/O 的准入条件。
  send_cancel_op_requests();
}

// 请求取消已登记的镜像管理操作并等待它们退出。
template <typename I>
void PreReleaseRequest<I>::send_cancel_op_requests() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << dendl;

  using klass = PreReleaseRequest<I>;
  // 用同一回调承接空队列的立即完成和有请求时的延后完成。
  Context *ctx = create_context_callback<
    klass, &klass::handle_cancel_op_requests>(this);
  // 镜像逐个发出取消请求，有在途请求时会登记完成等待者。
  m_image_ctx.cancel_async_requests(ctx);
}

// 取消阶段结束后才设置取锁要求。
template <typename I>
void PreReleaseRequest<I>::handle_cancel_op_requests(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << "r=" << r << dendl;

  // 此处要求等待取消完成的通知为零，不读取各请求的业务结果。
  ceph_assert(r == 0);

  // 开始阻止后续依赖持锁状态的请求越过分派层。
  send_set_require_lock();
}

// 按镜像当前特性决定是否限制读，以及是否需要发出首轮刷写。
template <typename I>
void PreReleaseRequest<I>::send_set_require_lock() {
  // 独占锁特性已关闭时不再要求后续请求取锁。
  if (!m_image_ctx.test_features(RBD_FEATURE_EXCLUSIVE_LOCK)) {
    // exclusive-lock was disabled, no need to block IOs
    // 即使跳过方向限制，也要等此前跟踪的操作结束。
    send_wait_for_ops();
    return;
  }

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << dendl;

  using klass = PreReleaseRequest<I>;
  // 两种限制都包含写方向，回调会收到下层刷新结果。
  Context *ctx = create_context_callback<
    klass, &klass::handle_set_require_lock>(this);

  // setting the lock as required will automatically cause the IO
  // queue to re-request the lock if any IO is queued
  // 克隆读时复制可能产生写入，日志或脏缓存特性也要求读等待持锁。
  if (m_image_ctx.clone_copy_on_read ||
      m_image_ctx.test_features(RBD_FEATURE_JOURNALING) ||
      m_image_ctx.test_features(RBD_FEATURE_DIRTY_CACHE)) {
    // 同时限制读写，关闭期间的刷写跳过镜像刷新。
    m_image_dispatch->set_require_lock(m_shutting_down,
                                       io::DIRECTION_BOTH, ctx);
  } else {
    // 其余场景仅限制写方向，普通读取仍可通过。
    m_image_dispatch->set_require_lock(m_shutting_down,
                                       io::DIRECTION_WRITE, ctx);
  }
}

// 首轮刷写返回后继续等待独占锁跟踪的操作。
template <typename I>
void PreReleaseRequest<I>::handle_set_require_lock(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << "r=" << r << dendl;

  // 刷写负值仅写日志，不撤销方向限制也不保存为准备错误。
  if (r < 0) {
    // IOs are still flushed regardless of the error
    lderr(cct) << "failed to set lock: " << cpp_strerror(r) << dendl;
  }

  // 已越过分派层的写入与锁管理器登记的操作分开等待。
  send_wait_for_ops();
}

// 等待此前通过独占锁操作入口登记的工作全部结束。
template <typename I>
void PreReleaseRequest<I>::send_wait_for_ops() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << dendl;

  // 将计数归零通知接到镜像准备阶段。
  Context *ctx = create_context_callback<
    PreReleaseRequest<I>, &PreReleaseRequest<I>::handle_wait_for_ops>(this);
  // 独占锁启动操作时增加计数，对应完成回调负责减计数。
  m_async_op_tracker.wait_for_ops(ctx);
}

// 计数器只通知等待结束，此处无需合并每个操作的结果。
template <typename I>
void PreReleaseRequest<I>::handle_wait_for_ops(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << dendl;

  // 在途操作结束后再与镜像刷新等状态动作协调。
  send_prepare_lock();
}

// 区分正常让锁与随锁管理器关闭而进行的释放。
template <typename I>
void PreReleaseRequest<I>::send_prepare_lock() {
  // 关闭时跳过镜像状态队列，析构也不会发出准备完成通知。
  if (m_shutting_down) {
    // 直接开始插件释放准备。
    send_process_plugin_release_lock();
    return;
  }

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << dendl;

  // release the lock if the image is not busy performing other actions
  // 普通路径等待镜像状态机发出就绪通知。
  Context *ctx = create_context_callback<
    PreReleaseRequest<I>, &PreReleaseRequest<I>::handle_prepare_lock>(this);
  // 将本次让锁排入镜像动作序列，避免与其他状态变更同时执行。
  m_image_ctx.state->prepare_lock(ctx);
}

// 镜像准备回调只推进流程，不把就绪结果存为释放错误。
template <typename I>
void PreReleaseRequest<I>::handle_prepare_lock(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << "r=" << r << dendl;

  // 即便就绪回调返回负值，此处仍进入插件清理。
  send_process_plugin_release_lock();
}

// 在镜像所有权锁保护下向各插件发出释放准备通知。
template <typename I>
void PreReleaseRequest<I>::send_process_plugin_release_lock() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << dendl;

  // 共享持锁期间，关闭路径不能摘除镜像上的独占锁指针。
  std::shared_lock owner_lock{m_image_ctx.owner_lock};
  // 把汇总结果转到工作队列，避免在当前持锁栈中继续清理。
  Context *ctx = create_async_context_callback(m_image_ctx, create_context_callback<
      PreReleaseRequest<I>,
      &PreReleaseRequest<I>::handle_process_plugin_release_lock>(this));
  // 注册表等待全部插件的释放钩子结束后才回调。
  m_image_ctx.plugin_registry->prerelease_exclusive_lock(ctx);
}

// 插件准备失败时提前返回，保留尚未撤下的日志与映射。
template <typename I>
void PreReleaseRequest<I>::handle_process_plugin_release_lock(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << "r=" << r << dendl;

  // 任一插件报告失败都会中止本请求后面的缓存和资源清理。
  if (r < 0) {
    lderr(cct) << "failed to handle plugins before releasing lock: "
               << cpp_strerror(r) << dendl;
    // 清除两个方向的限制，即使此前只要求写入取锁。
    m_image_dispatch->unset_require_lock(io::DIRECTION_BOTH);
    // 将插件错误传回锁管理器，普通让锁会跳过底层释放。
    save_result(r);
    // 提前结束仍会执行析构中的镜像状态收尾。
    finish();
    return;
  }

  // 插件已完成准备，接下来使镜像缓存失效。
  send_invalidate_cache();
}

// 让镜像分派器使本轮持锁期间的缓存失效，避免交接后沿用旧内容。
template <typename I>
void PreReleaseRequest<I>::send_invalidate_cache() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << dendl;

  // 在失效结果明确后决定是否能继续撤下资源。
  Context *ctx = create_context_callback<
      PreReleaseRequest<I>,
      &PreReleaseRequest<I>::handle_invalidate_cache>(this);
  // 从镜像分派链发起失效，独占锁层本身不保存数据缓存。
  m_image_ctx.io_image_dispatcher->invalidate_cache(ctx);
}

// 根据失效结果决定恢复通行还是继续刷写。
template <typename I>
void PreReleaseRequest<I>::handle_invalidate_cache(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << "r=" << r << dendl;

  // 被列入阻止名单或返回忙时仍继续，其他负值中断准备。
  if (r < 0 && r != -EBLOCKLISTED && r != -EBUSY) {
    lderr(cct) << "failed to invalidate cache: " << cpp_strerror(r)
               << dendl;
    // 资源尚未撤下，先解除读写两侧限制。
    m_image_dispatch->unset_require_lock(io::DIRECTION_BOTH);
    // 保存使释放准备中止的缓存错误。
    save_result(r);
    // 交回失败结果，不再运行后面的关闭阶段。
    finish();
    return;
  }

  // 成功和两类可容忍的错误均进入第二轮刷写。
  send_flush_io();
}

// 在缓存失效后再次排空下层 I/O，避免等待被本次让锁阻塞的刷新。
template <typename I>
void PreReleaseRequest<I>::send_flush_io() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << dendl;

  // ensure that all in-flight IO is flushed -- skipping the refresh layer
  // since it should have been flushed when the lock was required and now
  // refreshes are disabled / interlocked w/ this state machine.
  // 刷写完成后由回调继续等待观察者通知。
  auto ctx = create_context_callback<
      PreReleaseRequest<I>, &PreReleaseRequest<I>::handle_flush_io>(this);
  // 为这次内部刷写单独建立异步完成对象。
  auto aio_comp = io::AioCompletion::create_and_start(
    ctx, util::get_image_ctx(&m_image_ctx), librbd::io::AIO_TYPE_FLUSH);
  // 从独占锁层之后下发并明确跳过镜像刷新层。
  auto req = io::ImageDispatchSpec::create_flush(
    m_image_ctx, io::IMAGE_DISPATCH_LAYER_EXCLUSIVE_LOCK, aio_comp,
    io::FLUSH_SOURCE_EXCLUSIVE_LOCK_SKIP_REFRESH, {});
  // 这里只提交请求，后续清理由完成对象驱动。
  req->send();
}

// 第二轮刷写的错误不阻断后续资源清理。
template <typename I>
void PreReleaseRequest<I>::handle_flush_io(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << "r=" << r << dendl;

  // 负值仅记录，不能据此断言所有数据均已成功写入。
  if (r < 0) {
    lderr(cct) << "failed to flush IO: " << cpp_strerror(r) << dendl;
  }

  // 无论刷写结果如何，仍需等本端已发通知结束。
  send_flush_notifies();
}

// 清理日志和映射之前等待观察者的异步通知计数归零。
template <typename I>
void PreReleaseRequest<I>::send_flush_notifies() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << dendl;

  using klass = PreReleaseRequest<I>;
  // 用排空回调衔接日志关闭阶段。
  Context *ctx =
    create_context_callback<klass, &klass::handle_flush_notifies>(this);
  // 观察者等待发出的通知结束，各条通知的结果另行通知原调用方。
  m_image_ctx.image_watcher->flush(ctx);
}

// 通知排空后开始按依赖顺序撤下资源。
template <typename I>
void PreReleaseRequest<I>::handle_flush_notifies(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << dendl;

  // 排空事件应返回零，即使单条通知本身失败。
  ceph_assert(r == 0);
  // 先关闭日志，在此之前仍保留它可能依赖的对象映射。
  send_close_journal();
}

// 在镜像锁内移交日志引用，在锁外等待异步关闭。
template <typename I>
void PreReleaseRequest<I>::send_close_journal() {
  {
    // 独占镜像锁以排除同时查找或更新日志指针的路径。
    std::unique_lock image_locker{m_image_ctx.image_lock};
    // 用初始空指针换出日志，后续读者不能再经镜像取得它。
    std::swap(m_journal, m_image_ctx.journal);
  }

  // 本轮没有日志时无需等待关闭回调。
  if (m_journal == nullptr) {
    // 跳到对象映射清理，映射可独立于日志存在。
    send_close_object_map();
    return;
  }

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << dendl;

  using klass = PreReleaseRequest<I>;
  // 关闭回调负责归还换出的引用。
  Context *ctx = create_context_callback<klass, &klass::handle_close_journal>(
    this);
  // 释放镜像写锁后启动日志关闭，等待日志分派层移除。
  m_journal->close(ctx);
}

// 即使日志关闭出错也归还引用并继续处理对象映射。
template <typename I>
void PreReleaseRequest<I>::handle_close_journal(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << "r=" << r << dendl;

  // 部分日志事件可能未刷出，此处只记录错误并继续。
  if (r < 0) {
    // error implies some journal events were not flushed -- continue
    lderr(cct) << "failed to close journal: " << cpp_strerror(r) << dendl;
  }

  // 归还从镜像接管的引用，同时清除请求中的日志指针。
  m_journal->put();
  m_journal = nullptr;

  // 日志已退出，再撤下当前对象映射。
  send_close_object_map();
}

// 取走对象映射，等待映射自己的在途更新与解锁流程。
template <typename I>
void PreReleaseRequest<I>::send_close_object_map() {
  {
    // 独占镜像锁，使并发访问者只能看到交换前或交换后的入口。
    std::unique_lock image_locker{m_image_ctx.image_lock};
    // 换出映射并清空镜像入口，关闭期间由请求保管原引用。
    std::swap(m_object_map, m_image_ctx.object_map);
  }

  // 未启用映射或此前已降级时没有待关闭的实例。
  if (m_object_map == nullptr) {
    // 直接交回释放准备结果。
    send_unlock();
    return;
  }

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << dendl;

  using klass = PreReleaseRequest<I>;
  // 关闭回调关联本次换出的映射，避免再次读取已清空的镜像入口。
  Context *ctx = create_context_callback<
    klass, &klass::handle_close_object_map>(this, m_object_map);
  // 当前版本的映射先等待自身操作归零，再请求释放映射锁。
  m_object_map->close(ctx);
}

// 对象映射关闭后归还最后由本请求保管的映射引用。
template <typename I>
void PreReleaseRequest<I>::handle_close_object_map(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << "r=" << r << dendl;

  // 映射关闭失败仅记录，不改变本次准备结果。
  if (r < 0) {
    lderr(cct) << "failed to close object map: " << cpp_strerror(r) << dendl;
  }
  // 关闭回调已到达，无论结果如何都归还换出的引用。
  m_object_map->put();

  // 镜像侧资源清理结束，可交回底层解锁流程。
  send_unlock();
}

// 此处结束释放准备，实际镜像头解锁由锁管理器发起。
template <typename I>
void PreReleaseRequest<I>::send_unlock() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << dendl;

  // 正常路径经统一出口通知调用方。
  finish();
}

// 交回准备结果，普通让锁遇错跳过解锁，关闭路径仍会尝试解锁。
template <typename I>
void PreReleaseRequest<I>::finish() {
  // 将保存的插件或缓存错误传给上层，未保存错误则返回零。
  m_on_finish->complete(m_error_result);
  // 销毁请求，普通让锁在析构中解除镜像状态队列的等待。
  delete this;
}

} // namespace exclusive_lock
} // namespace librbd

template class librbd::exclusive_lock::PreReleaseRequest<librbd::ImageCtx>;
