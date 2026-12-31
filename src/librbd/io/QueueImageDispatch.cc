// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/io/QueueImageDispatch.h"
#include "common/dout.h"
#include "common/Cond.h"
#include "librbd/AsioEngine.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "librbd/io/AioCompletion.h"
#include "librbd/io/FlushTracker.h"
#include "librbd/io/ImageDispatchSpec.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::io::QueueImageDispatch: " << this \
                           << " " << __func__ << ": "

namespace librbd {
namespace io {

// 每个镜像队列独立记录冲刷需要等待的请求。
template <typename I>
QueueImageDispatch<I>::QueueImageDispatch(I* image_ctx)
  : m_image_ctx(image_ctx), m_flush_tracker(new FlushTracker<I>(image_ctx)) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 5) << "ictx=" << image_ctx << dendl;
}

// 跟踪器的等待队列应在销毁前清空。
template <typename I>
QueueImageDispatch<I>::~QueueImageDispatch() {
  delete m_flush_tracker;
}

// 关闭时解除本层的冲刷等待。
template <typename I>
void QueueImageDispatch<I>::shut_down(Context* on_finish) {
  // 跟踪器在自己的锁外完成取出的等待回调。
  m_flush_tracker->shut_down();
  // 本层清理结束即可通知调度器。
  on_finish->complete(0);
}

// 读请求只需决定是否异步续派。
template <typename I>
bool QueueImageDispatch<I>::read(
    AioCompletion* aio_comp, Extents &&image_extents, ReadResult &&read_result,
    IOContext io_context, int op_flags, int read_flags,
    const ZTracer::Trace &parent_trace, uint64_t tid,
    std::atomic<uint32_t>* image_dispatch_flags,
    DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "tid=" << tid << dendl;

  // 传入读标志，保持原来的完成回调。
  return enqueue(true, tid, dispatch_result, on_finish, on_dispatched);
}

// 普通写按镜像事务编号排队。
template <typename I>
bool QueueImageDispatch<I>::write(
    AioCompletion* aio_comp, Extents &&image_extents, bufferlist &&bl,
    int op_flags, const ZTracer::Trace &parent_trace,
    uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
    DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "tid=" << tid << dendl;

  // 传入写标志，以便异步移交前登记本次修改。
  return enqueue(false, tid, dispatch_result, on_finish, on_dispatched);
}

// 丢弃沿用写队列的顺序约束。
template <typename I>
bool QueueImageDispatch<I>::discard(
    AioCompletion* aio_comp, Extents &&image_extents,
    uint32_t discard_granularity_bytes, const ZTracer::Trace &parent_trace,
    uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
    DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "tid=" << tid << dendl;

  // 此时还未按对象和丢弃粒度裁剪范围。
  return enqueue(false, tid, dispatch_result, on_finish, on_dispatched);
}

// 将整笔重复写留给下一层解析。
template <typename I>
bool QueueImageDispatch<I>::write_same(
    AioCompletion* aio_comp, Extents &&image_extents, bufferlist &&bl,
    int op_flags, const ZTracer::Trace &parent_trace,
    uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
    DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "tid=" << tid << dendl;

  return enqueue(false, tid, dispatch_result, on_finish, on_dispatched);
// 冲刷只需等待这一笔请求的最终回调。
}

template <typename I>
// 比较写入队时保留比较缓冲区及失配位置指针。
bool QueueImageDispatch<I>::compare_and_write(
    AioCompletion* aio_comp, Extents &&image_extents,
    bufferlist &&cmp_bl, bufferlist &&bl, uint64_t *mismatch_offset,
    int op_flags, const ZTracer::Trace &parent_trace,
    uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
    DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "tid=" << tid << dendl;

  // 即使随后比较失败，也走写请求的注销路径。
  return enqueue(false, tid, dispatch_result, on_finish, on_dispatched);
}

// 冲刷在当前层建立等待边界。
template <typename I>
bool QueueImageDispatch<I>::flush(
    AioCompletion* aio_comp, FlushSource flush_source,
    const ZTracer::Trace &parent_trace, uint64_t tid,
    std::atomic<uint32_t>* image_dispatch_flags,
    DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "tid=" << tid << dendl;

  // 回调成功后从下一层继续，避免再次排队。
  *dispatch_result = DISPATCH_RESULT_CONTINUE;
  // 没有在途写时可同步续派，否则等待登记时边界内的写结束。
  m_flush_tracker->flush(on_dispatched);
  return true;
}

// 最终结果由原回调传播，本层只关心请求是否结束。
template <typename I>
void QueueImageDispatch<I>::handle_finished(int r, uint64_t tid) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "tid=" << tid << dendl;

  // 移除编号后跟踪器可唤醒已满足条件的冲刷。
  m_flush_tracker->finish_io(tid);
}

// 在调用线程继续和投递到镜像执行器之间选择。
template <typename I>
bool QueueImageDispatch<I>::enqueue(
    bool read_op, uint64_t tid, DispatchResult* dispatch_result,
    Context** on_finish, Context* on_dispatched) {
  // 关闭非阻塞提交时让调度循环直接前进，不包装完成回调。
  if (!m_image_ctx->non_blocking_aio) {
    return false;
  }

  // 只有修改类请求会阻挡本层冲刷。
  if (!read_op) {
    // 先登记再投递，覆盖已入队但尚未开始下层处理的时间。
    m_flush_tracker->start_io(tid);
    // 按值保存替换前的回调，避免完成时再次调用自身。
    // 这里包装的是镜像调度完成链，完成对象发出完成通知后才会调用它。
    *on_finish = new LambdaContext([this, tid, on_finish=*on_finish](int r) {
        // 先解除本层等待，原回调执行后请求可能已释放。
        handle_finished(r, tid);
        // 将下层结果原样传回，包括失败码。
        on_finish->complete(r);
      });
  }

  // 投递前写好续派状态，执行器收到回调即可继续。
  *dispatch_result = DISPATCH_RESULT_CONTINUE;
  // 零表示排队阶段成功，实际读写仍由后续层执行。
  m_image_ctx->asio_engine->post(on_dispatched, 0);
  // 已安排回调，阻止当前线程重复下发。
  return true;
}

} // namespace io
} // namespace librbd

template class librbd::io::QueueImageDispatch<librbd::ImageCtx>;
