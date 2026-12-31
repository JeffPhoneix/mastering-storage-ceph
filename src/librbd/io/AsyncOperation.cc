// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/io/AsyncOperation.h"
#include "include/ceph_assert.h"
#include "common/dout.h"
#include "librbd/AsioEngine.h"
#include "librbd/ImageCtx.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::io::AsyncOperation: "

namespace librbd {
namespace io {

namespace {

// 在操作链锁外批量交付已满足先后约束的刷新回调。
struct C_CompleteFlushes : public Context {
  // 通过关联镜像取得所有权读锁。
  ImageCtx *image_ctx;
  // 接管已摘链操作移出的等待列表。
  std::list<Context *> flush_contexts;

  // 移走列表后投递任务无需再引用原操作节点。
  explicit C_CompleteFlushes(ImageCtx *image_ctx,
                             std::list<Context *> &&flush_contexts)
    : image_ctx(image_ctx), flush_contexts(std::move(flush_contexts)) {
  }
  // 在同一次所有权读锁保护下依次恢复刷新。
  void finish(int r) override {
    // 允许并发读取所有权状态，阻止这些回调之间插入所有权写侧变更。
    std::shared_lock owner_locker{image_ctx->owner_lock};
    // 依次取出本批所有等待者。
    while (!flush_contexts.empty()) {
      Context *flush_ctx = flush_contexts.front();
      // 在执行可能释放上下文的回调前先移除列表项。
      flush_contexts.pop_front();

      ldout(image_ctx->cct, 20) << "completed flush: " << flush_ctx << dendl;
      // 零只表示更早操作已退出，后续仍可发出对象刷新。
      flush_ctx->complete(0);
    }
  }
};

} // anonymous namespace

// 以插入链首的顺序确定本操作与刷新之间的先后。
void AsyncOperation::start_op(ImageCtx &image_ctx) {
  // 摘链不会清空镜像指针，因此节点仅能启动一次。
  ceph_assert(m_image_ctx == NULL);
  m_image_ctx = &image_ctx;

  ldout(m_image_ctx->cct, 20) << this << " " << __func__ << dendl;
  // 与刷新查找前序节点及完成摘链互斥。
  std::lock_guard l{m_image_ctx->async_ops_lock};
  // 新操作放在头部，沿后继方向才能找到更早操作。
  m_image_ctx->async_ops.push_front(&m_xlist_item);
}

// 允许乱序摘链，但等待者必须等到全部更早操作也退出。
void AsyncOperation::finish_op() {
  ldout(m_image_ctx->cct, 20) << this << " " << __func__ << dendl;

  {
    // 在同一临界区确定后继、摘链并移交等待者，避免后继先退出。
    std::lock_guard l{m_image_ctx->async_ops_lock};
    xlist<AsyncOperation *>::iterator iter(&m_xlist_item);
    // 删除当前节点前先定位仍在途的最近一个更早节点。
    ++iter;
    // 只有仍在链上的操作才能成功摘除自己。
    ceph_assert(m_xlist_item.remove_myself());

    // linked list stored newest -> oldest ops
    // 有更早节点且本节点承接了刷新时，暂时不能通知。
    if (!iter.end() && !m_flush_contexts.empty()) {
      ldout(m_image_ctx->cct, 20) << "moving flush contexts to previous op: "
                                  << *iter << dendl;
      // 追加到对方已有等待者之后，由它继续向链尾传递。
      (*iter)->m_flush_contexts.insert((*iter)->m_flush_contexts.end(),
                                       m_flush_contexts.begin(),
                                       m_flush_contexts.end());
      // 已移交的回调不能再从本节点完成。
      return;
    }
  }

  // 没有更早节点且确有等待者时才分配批量任务。
  if (!m_flush_contexts.empty()) {
    // 把回调列表移出，使任务可以晚于本节点销毁执行。
    C_CompleteFlushes *ctx = new C_CompleteFlushes(m_image_ctx,
                                                   std::move(m_flush_contexts));
    // 释放链表锁后再投递，避免在摘链栈上进入后续刷新。
    m_image_ctx->asio_engine->post(ctx, 0);
  }
}

// 以当前节点为界登记刷新，避免等待发起刷新本身的操作。
void AsyncOperation::flush(Context* on_finish) {
  {
    // 与摘链共用锁，查到的节点在挂入回调之前不能退出。
    std::lock_guard locker{m_image_ctx->async_ops_lock};
    xlist<AsyncOperation *>::iterator iter(&m_xlist_item);
    // 跳过自身及链首方向较新的请求。
    ++iter;

    // linked list stored newest -> oldest ops
    // 只需挂到最近的更早节点，后续摘链会逐级传递。
    if (!iter.end()) {
      // 在锁内交出回调，完成方从此负责唤醒。
      (*iter)->m_flush_contexts.push_back(on_finish);
      return;
    }
  }

  // 没有更早操作也异步恢复，让调用者先退出持锁路径。
  m_image_ctx->asio_engine->post(on_finish, 0);
}

} // namespace io
} // namespace librbd
