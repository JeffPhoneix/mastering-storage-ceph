// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/image/CloseRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/ConfigWatcher.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/ImageWatcher.h"
#include "librbd/ObjectMap.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/io/AioCompletion.h"
#include "librbd/io/ImageDispatcher.h"
#include "librbd/io/ImageDispatchSpec.h"
#include "librbd/io/ObjectDispatcherInterface.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::image::CloseRequest: "

namespace librbd {
namespace image {

using util::create_async_context_callback;
using util::create_context_callback;

// 为正常关闭和打开回退建立共用的清理状态。
template <typename I>
CloseRequest<I>::CloseRequest(I *image_ctx, Context *on_finish)
  : m_image_ctx(image_ctx), m_on_finish(on_finish), m_error_result(0),
    m_exclusive_lock(nullptr) {
  // 各阶段允许组件缺失，但必须有可供清理的镜像上下文。
  ceph_assert(image_ctx != nullptr);
}

// 首先停止配置更新，避免关闭期间重新应用配置。
template <typename I>
void CloseRequest<I>::send() {
  // 打开流程可能在创建配置监听器前就已失败。
  if (m_image_ctx->config_watcher != nullptr) {
    // 从配置变更路径注销后才销毁监听器。
    m_image_ctx->config_watcher->shut_down();

    // 清除镜像持有的指针，避免后续清理再次访问。
    delete m_image_ctx->config_watcher;
    m_image_ctx->config_watcher = nullptr;
  }

  // 接着阻断通过镜像监听器进入的远端请求。
  send_block_image_watcher();
}

// 在拆除锁和分发层前先阻止新通知。
template <typename I>
void CloseRequest<I>::send_block_image_watcher() {
  // 未初始化镜像监听器时仍需关闭本地更新监听器。
  if (m_image_ctx->image_watcher == nullptr) {
    send_shut_down_update_watchers();
    return;
  }

  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  // prevent incoming requests from our peers
  // 此时只阻止通知，独占锁关闭后才注销监听。
  m_image_ctx->image_watcher->block_notifies(create_context_callback<
    CloseRequest<I>, &CloseRequest<I>::handle_block_image_watcher>(this));
}

// 阻止通知的回调不保存错误，继续关闭更新监听器。
template <typename I>
void CloseRequest<I>::handle_block_image_watcher(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << r << dendl;

  send_shut_down_update_watchers();
}

// 让镜像状态机收尾本地更新订阅。
template <typename I>
void CloseRequest<I>::send_shut_down_update_watchers() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  // 将完成回调转到异步队列，避免在监听器内部直接进入刷新。
  m_image_ctx->state->shut_down_update_watchers(create_async_context_callback(
    *m_image_ctx, create_context_callback<
      CloseRequest<I>, &CloseRequest<I>::handle_shut_down_update_watchers>(this)));
}

// 更新监听器清理失败也不能中止后续资源释放。
template <typename I>
void CloseRequest<I>::handle_shut_down_update_watchers(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << r << dendl;

  // 保留最早的可报告错误，后续仍会执行刷新。
  save_result(r);
  if (r < 0) {
    lderr(cct) << "failed to shut down update watchers: " << cpp_strerror(r)
               << dendl;
  }

  // 此时分发层和锁仍可用于排空在途操作。
  send_flush();
}

// 通过正常镜像分发路径发出关闭来源的刷新。
template <typename I>
void CloseRequest<I>::send_flush() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  // 共享持有所有者锁直到提交结束，避免期间切换锁所有权相关状态。
  std::shared_lock owner_locker{m_image_ctx->owner_lock};
  // 把镜像级完成通知接回关闭流程。
  auto ctx = create_context_callback<
    CloseRequest<I>, &CloseRequest<I>::handle_flush>(this);
  // 创建并启动一次刷新完成对象，跟踪这次异步操作。
  auto aio_comp = io::AioCompletion::create_and_start(ctx, m_image_ctx,
                                                      io::AIO_TYPE_FLUSH);
  // 从接口起始层进入分发，关闭来源会先等待在途操作再发对象刷新。
  auto req = io::ImageDispatchSpec::create_flush(
    *m_image_ctx, io::IMAGE_DISPATCH_LAYER_API_START, aio_comp,
    io::FLUSH_SOURCE_SHUTDOWN, {});
  // 提交后由完成回调推进，离开作用域即释放共享锁。
  req->send();
}

// 刷新失败仅记录，不计入最终保存的关闭错误。
template <typename I>
void CloseRequest<I>::handle_flush(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << r << dendl;

  if (r < 0) {
    lderr(cct) << "failed to flush IO: " << cpp_strerror(r) << dendl;
  }

  // 无论刷新结果如何都必须释放独占锁相关资源。
  send_shut_down_exclusive_lock();
}

// 区分有独占锁的关闭流程和仅持有快照对象映射的情况。
template <typename I>
void CloseRequest<I>::send_shut_down_exclusive_lock() {
  {
    // 先独占所有者锁，稳定镜像当前的独占锁指针。
    std::unique_lock owner_locker{m_image_ctx->owner_lock};
    // 保留指针以便镜像解除绑定后仍能归还引用。
    m_exclusive_lock = m_image_ctx->exclusive_lock;

    // if reading a snapshot -- possible object map is open
    // 再独占镜像锁，保护对象映射的检查和摘除。
    std::unique_lock image_locker{m_image_ctx->image_lock};
    // 没有独占锁接管清理时，快照仍可能持有对象映射。
    if (m_exclusive_lock == nullptr && m_image_ctx->object_map) {
      // 归还映射引用并立即清空镜像中的指针。
      m_image_ctx->object_map->put();
      m_image_ctx->object_map = nullptr;
    }
  }

  // 两把本地锁都已释放，无独占锁时直接进入注销监听。
  if (m_exclusive_lock == nullptr) {
    send_unregister_image_watcher();
    return;
  }

  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  // in-flight IO will be flushed and in-flight requests will be canceled
  // before releasing lock
  // 异步关闭独占锁，让其先处理在途请求、日志及对象映射。
  m_exclusive_lock->shut_down(create_context_callback<
    CloseRequest<I>, &CloseRequest<I>::handle_shut_down_exclusive_lock>(this));
}

// 检查独占锁关闭的后置条件，再释放保存的引用。
template <typename I>
void CloseRequest<I>::handle_shut_down_exclusive_lock(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << r << dendl;

  {
    // 按所有者锁在先的顺序读取镜像上的锁绑定。
    std::shared_lock owner_locker{m_image_ctx->owner_lock};
    // 关闭完成时镜像已不应再指向独占锁。
    ceph_assert(m_image_ctx->exclusive_lock == nullptr);

    // object map and journal closed during exclusive lock shutdown
    // 在镜像共享锁内确认日志和对象映射也已摘除。
    std::shared_lock image_locker{m_image_ctx->image_lock};
    ceph_assert(m_image_ctx->journal == nullptr);
    ceph_assert(m_image_ctx->object_map == nullptr);
  }

  // 退出锁区后归还原锁对象引用，清空请求内的暂存指针。
  m_exclusive_lock->put();
  m_exclusive_lock = nullptr;

  // 保存锁关闭错误，仍继续拆除镜像监听。
  save_result(r);
  if (r < 0) {
    lderr(cct) << "failed to shut down exclusive lock: " << cpp_strerror(r)
               << dendl;
  }

  send_unregister_image_watcher();
}

// 在锁关闭后注销镜像头监听，避免过早拆除通知通道。
template <typename I>
void CloseRequest<I>::send_unregister_image_watcher() {
  // 打开不完整时可能没有监听器，可直接等待预读。
  if (m_image_ctx->image_watcher == nullptr) {
    send_flush_readahead();
    return;
  }

  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  // 等注销应答后再进入预读排空阶段。
  m_image_ctx->image_watcher->unregister_watch(create_context_callback<
    CloseRequest<I>, &CloseRequest<I>::handle_unregister_image_watcher>(this));
}

// 将注销失败归入关闭结果，保留后续排空步骤。
template <typename I>
void CloseRequest<I>::handle_unregister_image_watcher(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << r << dendl;

  // 仅在此前未记录错误时保留本次失败。
  save_result(r);
  if (r < 0) {
    lderr(cct) << "failed to unregister image watcher: " << cpp_strerror(r)
               << dendl;
  }

  // 注销完成仍可能有预读访问对象层。
  send_flush_readahead();
}

// 在关闭分发器前等待已发出的预读结束。
template <typename I>
void CloseRequest<I>::send_flush_readahead() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  // 用异步回调衔接，即使没有待完成预读也通过队列继续。
  m_image_ctx->readahead.wait_for_pending(create_async_context_callback(
    *m_image_ctx, create_context_callback<
      CloseRequest<I>, &CloseRequest<I>::handle_flush_readahead>(this)));
}

// 预读等待回调只负责推进，不改变已保存的错误。
template <typename I>
void CloseRequest<I>::handle_flush_readahead(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << r << dendl;

  send_shut_down_image_dispatcher();
}

// 从上到下拆除分发层，先停止镜像级请求处理。
template <typename I>
void CloseRequest<I>::send_shut_down_image_dispatcher() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  // 等待镜像分发器完成自己的关闭流程。
  m_image_ctx->io_image_dispatcher->shut_down(create_context_callback<
    CloseRequest<I>,
    &CloseRequest<I>::handle_shut_down_image_dispatcher>(this));
}

// 镜像层关闭返回后才能继续拆除对象层。
template <typename I>
void CloseRequest<I>::handle_shut_down_image_dispatcher(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << r << dendl;

  // 保存镜像层错误，不能因此跳过对象层清理。
  save_result(r);
  if (r < 0) {
    lderr(cct) << "failed to shut down image dispatcher: "
               << cpp_strerror(r) << dendl;
  }

  send_shut_down_object_dispatcher();
}

// 关闭承载对象缓存和调度策略的分发器。
template <typename I>
void CloseRequest<I>::send_shut_down_object_dispatcher() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  // 将各对象层的关闭交给分发器协调，等待统一应答。
  m_image_ctx->io_object_dispatcher->shut_down(create_context_callback<
    CloseRequest<I>,
    &CloseRequest<I>::handle_shut_down_object_dispatcher>(this));
}

// 对象层关闭后还需给排队的操作回调执行机会。
template <typename I>
void CloseRequest<I>::handle_shut_down_object_dispatcher(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << r << dendl;

  // 记录对象层错误，继续处理队列和父镜像。
  save_result(r);
  if (r < 0) {
    lderr(cct) << "failed to shut down object dispatcher: "
               << cpp_strerror(r) << dendl;
  }

  send_flush_op_work_queue();
}

// 在镜像操作队列中放入一个成功回调作为顺序标记。
template <typename I>
void CloseRequest<I>::send_flush_op_work_queue() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  // 排队只确定后续步骤的执行位置，不代表队列永久为空。
  m_image_ctx->op_work_queue->queue(create_context_callback<
    CloseRequest<I>, &CloseRequest<I>::handle_flush_op_work_queue>(this), 0);
}

// 执行到队列标记后才开始关闭父链。
template <typename I>
void CloseRequest<I>::handle_flush_op_work_queue(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << r << dendl;
  send_close_parent();
}

// 子镜像分发层已关闭，可释放其读取依赖的父上下文。
template <typename I>
void CloseRequest<I>::send_close_parent() {
  // 没有打开父镜像时直接等待监听器收尾。
  if (m_image_ctx->parent == nullptr) {
    send_flush_image_watcher();
    return;
  }

  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  // 交由父镜像状态机关闭，再切回子镜像队列处理结果。
  m_image_ctx->parent->state->close(create_async_context_callback(
    *m_image_ctx, create_context_callback<
      CloseRequest<I>, &CloseRequest<I>::handle_close_parent>(this)));
}

// 父镜像关闭回调负责解除本地引用和连接。
template <typename I>
void CloseRequest<I>::handle_close_parent(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << r << dendl;

  // 即使关闭报错，也不再通过子镜像引用该父上下文。
  m_image_ctx->parent = nullptr;
  // 存在独立集群连接时，必须在父镜像关闭后才释放。
  if (m_image_ctx->parent_rados != nullptr) {
    delete m_image_ctx->parent_rados;
    m_image_ctx->parent_rados = nullptr;
  }

  // 父镜像失败可作为首个关闭错误，仍要完成监听器清理。
  save_result(r);
  if (r < 0) {
    lderr(cct) << "error closing parent image: " << cpp_strerror(r) << dendl;
  }
  send_flush_image_watcher();
}

// 注销监听后再等待监听器内部尚未完成的工作。
template <typename I>
void CloseRequest<I>::send_flush_image_watcher() {
  // 从未创建监听器时可以直接结束。
  if (m_image_ctx->image_watcher == nullptr) {
    finish();
    return;
  }

  // 等最后的监听器回调到达后才销毁镜像本地资源。
  m_image_ctx->image_watcher->flush(create_context_callback<
    CloseRequest<I>, &CloseRequest<I>::handle_flush_image_watcher>(this));
}

// 汇入监听器排空结果，至此不再安排其他异步阶段。
template <typename I>
void CloseRequest<I>::handle_flush_image_watcher(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << r << dendl;

  if (r < 0) {
    lderr(cct) << "error flushing image watcher: " << cpp_strerror(r) << dendl;
  }
  // 保留首错后统一完成关闭。
  save_result(r);
  finish();
}

// 先清理镜像本地资源，再通知状态机或打开失败路径。
template <typename I>
void CloseRequest<I>::finish() {
  // 释放已停止使用的镜像监听器等本地设施。
  m_image_ctx->shutdown();
  // 交回保存的错误，回调后只销毁本请求。
  m_on_finish->complete(m_error_result);
  delete this;
}

} // namespace image
} // namespace librbd

template class librbd::image::CloseRequest<librbd::ImageCtx>;
