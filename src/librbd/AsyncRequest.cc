// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/AsyncRequest.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"

namespace librbd
{

// 创建时就纳入镜像取消范围，无需等到发送第一步。
template <typename T>
AsyncRequest<T>::AsyncRequest(T &image_ctx, Context *on_finish)
  : m_image_ctx(image_ctx), m_on_finish(on_finish), m_canceled(false),
    m_xlist_item(this) {
  // 最终通知无空指针分支，构造时先验证接收者。
  ceph_assert(m_on_finish != NULL);
  // 节点已绑定本对象，此时才能加入镜像链表。
  start_request();
}

// 析构不负责通知，正常完成必须先走摘链流程。
template <typename T>
AsyncRequest<T>::~AsyncRequest() {
}

// 将阶段结果带到镜像操作队列，出队后再执行完成判断。
template <typename T>
void AsyncRequest<T>::async_complete(int r) {
  // 例如调整大小在启动前发现取消时，会经此队列交付可重启错误。
  m_image_ctx.op_work_queue->queue(create_callback_context(), r);
}

// 让对象操作的异步结果直接回到本请求的完成入口。
template <typename T>
librados::AioCompletion *AsyncRequest<T>::create_callback_completion() {
  return util::create_rados_callback(this);
}

// 适配以普通上下文交付结果的子操作。
template <typename T>
Context *AsyncRequest<T>::create_callback_context() {
  return util::create_context_callback(this);
}

// 显式指定异步入口，使子操作完成时先排队。
template <typename T>
Context *AsyncRequest<T>::create_async_callback_context() {
  return util::create_context_callback<AsyncRequest<T>,
                                       &AsyncRequest<T>::async_complete>(this);
}

// 在镜像上登记可取消请求，直到最终完成才移除。
template <typename T>
void AsyncRequest<T>::start_request() {
  // 与取消遍历共用一把锁，避免遍历看到半插入的节点。
  std::lock_guard async_ops_locker{m_image_ctx.async_ops_lock};
  // 以成员节点登记，请求结束前节点地址必须有效。
  m_image_ctx.async_requests.push_back(&m_xlist_item);
}

// 结束在途登记，并在链表清空时接管等待通知。
template <typename T>
void AsyncRequest<T>::finish_request() {
  // 局部保存本轮等待者，使通知可以离开镜像锁执行。
  decltype(m_image_ctx.async_requests_waiters) waiters;
  {
    // 将摘链、判断空表和取走等待者合成一次锁内操作。
    std::lock_guard async_ops_locker{m_image_ctx.async_ops_lock};
    // 节点必须仍在链上，重复结束会违反该约束。
    ceph_assert(m_xlist_item.remove_myself());

    // 还有其他请求时保留等待者，由最后一个请求接手。
    if (m_image_ctx.async_requests.empty()) {
      // 整批移出，后续新登记的等待者不会混入本轮。
      waiters = std::move(m_image_ctx.async_requests_waiters);
    }
  }

  // 锁外逐个通知，允许回调再次进入镜像请求管理路径。
  for (auto ctx : waiters) {
    // 零只表示这批请求已排空，单个请求的错误另交发起者。
    ctx->complete(0);
  }
}

} // namespace librbd

#ifndef TEST_F
template class librbd::AsyncRequest<librbd::ImageCtx>;
#endif
