// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_ASIO_CONTEXT_WQ_H
#define CEPH_LIBRBD_ASIO_CONTEXT_WQ_H

#include "include/common_fwd.h"
#include "include/Context.h"
#include <atomic>
#include <memory>
#include <boost/asio/io_context.hpp>
#include <boost/asio/strand.hpp>
#include <boost/asio/post.hpp>

namespace librbd {
namespace asio {

// 在同一条 strand 上串行执行旧式 Context 回调，允许不同线程向队列投递。
class ContextWQ {
public:
  // 借用 AsioEngine 提供的运行环境，调用方需维持其生命周期直到排空结束。
  explicit ContextWQ(CephContext* cct, boost::asio::io_context& io_context);
  // 销毁前须停止外部投递，析构期间仍需有线程能执行队列中的回调。
  ~ContextWQ();

  // 同步等到在途回调数为零，在本队列的回调内调用会因自身尚未扣减而死锁。
  void drain();

  // 将完成 ctx 的责任交给队列，默认以零表示成功，也可传入调用方已有的错误码。
  void queue(Context *ctx, int r = 0) {
    // 投递前先计数，让并发排空者也能看见已登记但尚未执行的回调。
    ++m_queued_ops;

    // ensure all legacy ContextWQ users are dispatched sequentially for
    // backwards compatibility (i.e. might not be concurrent thread-safe)
    // 按值保存指针和结果，哪怕从同一条 strand 投递也不在当前调用栈内执行。
    boost::asio::post(*m_strand, [this, ctx, r]() {
      // 原样交付结果，默认的 complete 在 finish 返回后会删除 ctx。
      ctx->complete(r);

      // 当前回调仍应占一个计数，防止无符号计数在扣减时下溢。
      ceph_assert(m_queued_ops > 0);
      // 等 complete 返回再扣减，回调中追加的任务此时已单独计数。
      --m_queued_ops;
    });
  }

private:
  // 借用 Ceph 上下文记录队列的创建、排空和销毁。
  CephContext* m_cct;
  // 与引擎共享事件循环，队列排空时仍需它调度剩余回调。
  boost::asio::io_context& m_io_context;
  // 用事件循环的执行器类型指定 strand 将任务交给谁运行。
  using executor_type = boost::asio::io_context::executor_type;
  // 每个队列独占一条 strand，串行范围仅限投递到这里的任务。
  std::unique_ptr<boost::asio::strand<executor_type>> m_strand;

  // 以回调为单位跨线程统计已登记且尚未返回的任务，排空检查本身不计入。
  std::atomic<uint64_t> m_queued_ops;

  // 每次复查沿用同一个等待对象，只有观察到零时才通知 drain 返回。
  void drain_handler(Context* ctx);

};

} // namespace asio
} // namespace librbd

#endif // CEPH_LIBRBD_ASIO_CONTEXT_WQ_H
