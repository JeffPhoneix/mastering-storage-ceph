// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/AsyncObjectThrottle.h"
#include "librbd/AsyncRequest.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"

#include <shared_mutex> // for std::shared_lock

namespace librbd
{

// 绑定本批的工厂、完成通知和编号范围，初始没有在途项或错误。
template <typename T>
AsyncObjectThrottle<T>::AsyncObjectThrottle(
    const AsyncRequest<T>* async_request, T &image_ctx,
    const ContextFactory& context_factory, Context *ctx,
    ProgressContext *prog_ctx, uint64_t object_no, uint64_t end_object_no)
  : m_lock(ceph::make_mutex(
      util::unique_lock_name("librbd::AsyncThrottle::m_lock", this))),
    m_async_request(async_request), m_image_ctx(image_ctx),
    m_context_factory(context_factory), m_ctx(ctx), m_prog_ctx(prog_ctx),
    m_object_no(object_no), m_end_object_no(end_object_no), m_current_ops(0),
    m_ret(0)
{
}

// 在调用者持锁期间填充首批并发名额。
template <typename T>
void AsyncObjectThrottle<T>::start_ops(uint64_t max_concurrent) {
  // 单项发送可能检查独占锁所有者，首批沿用调用方的保护。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  bool complete;
  {
    // 把首次派发和在途计数更新放在一起，防止快速回调先扣减计数。
    std::lock_guard l{m_lock};
    // 每轮最多占用一个名额，并发上限为零时循环不会发出任何请求。
    for (uint64_t i = 0; i < max_concurrent; ++i) {
      start_next_op();
      // 已失败且无人会回调时，直接由启动路径收尾。
      if (m_ret < 0 && m_current_ops == 0) {
	break;
      }
    }
    // 在锁内决定完成权，解锁后最后一个回调可能立即释放本实例。
    complete = (m_current_ops == 0);
  }
  // 空范围或全部同步结束时也要通知上层。
  if (complete) {
    // avoid re-entrant callback
    // 把结果交给工作队列，避免在调用者持锁的栈上重入。
    m_image_ctx.op_work_queue->queue(m_ctx, m_ret);
    // 队列已接管总回调，无需保留调度器。
    delete this;
  }
}

// 接收一个异步结果，尝试用空出的名额继续派发。
template <typename T>
void AsyncObjectThrottle<T>::finish_op(int r) {
  bool complete;
  {
    // 回调重新按所有权锁、批次锁的顺序取锁，补发时稳定独占锁指针。
    std::shared_lock owner_locker{m_image_ctx.owner_lock};
    std::lock_guard locker{m_lock};
    // 先归还名额，再决定是否还有可启动的任务。
    --m_current_ops;
    // 异步报告对象不存在可继续，其他负值只保留最先观察到的错误。
    if (r < 0 && r != -ENOENT && m_ret == 0) {
      m_ret = r;
    }

    // 有错时不会再发新项，已在途的请求仍逐个返回。
    start_next_op();
    // 补发后仍为零才由本次回调结束整批。
    complete = (m_current_ops == 0);
  }
  // 释放两把锁后直接通知上层，允许其启动下一阶段。
  if (complete) {
    m_ctx->complete(m_ret);
    // 最后一次回调已交付，后续不再访问本实例。
    delete this;
  }
}

// 在同一名额内向前扫描，直到异步接收一项或禁止继续。
template <typename T>
void AsyncObjectThrottle<T>::start_next_op() {
  bool done = false;
  while (!done) {
    // 只在派发边界检查取消，已有错误优先于取消结果。
    if (m_async_request != NULL && m_async_request->is_canceled() &&
        m_ret == 0) {
      // allow in-flight ops to complete, but don't start new ops
      // 把重启信号交给上层，本批不会重放已完成的项。
      m_ret = -ERESTART;
      return;
    } else if (m_ret != 0 || m_object_no >= m_end_object_no) {
      // 已有失败或到达排他上界时不再分配编号。
      return;
    }

    // 在批次锁内领号，乱序返回的多个回调不会重复派发。
    uint64_t ono = m_object_no++;
    // 工厂决定编号含义，例如写时复制在此按下标为同一对象选择不同快照。
    C_AsyncObjectThrottle<T> *ctx = m_context_factory(*this, ono);

    // 返回值决定上下文是否已移交异步路径。
    int r = ctx->send();
    // 启动失败没有后续回调，此处连同步返回的对象不存在也记为错误。
    if (r < 0) {
      m_ret = r;
      delete ctx;
      return;
    } else if (r > 0) {
      // op completed immediately
      // 同步完成由本轮释放上下文，继续寻找需要等待的项。
      delete ctx;
    } else {
      // 只有返回零才需要以后由 finish_op 抵销计数。
      ++m_current_ops;
      done = true;
    }
    // 进度按已尝试且未报启动错误的编号报告，不表示数据已写完。
    if (m_prog_ctx != NULL) {
      r = m_prog_ctx->update_progress(ono, m_end_object_no);
      // 进度接收者拒绝继续时保留已发请求，等其回调后再报错。
      if (r < 0) {
        m_ret = r;
      }
    }
  }
}

} // namespace librbd

#ifndef TEST_F
template class librbd::AsyncObjectThrottle<librbd::ImageCtx>;
#endif
