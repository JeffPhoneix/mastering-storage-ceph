// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/io/WriteBlockImageDispatch.h"
#include "common/dout.h"
#include "common/Cond.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/io/AioCompletion.h"
#include "librbd/io/ImageDispatchSpec.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::io::WriteBlockImageDispatch: " << this \
                           << " " << __func__ << ": "

namespace librbd {
namespace io {

// 将排空在途写之后那次刷写的完成事件转交给整批阻塞申请者。
template <typename I>
struct WriteBlockImageDispatch<I>::C_BlockedWrites : public Context {
  // 借用发起刷写的分发层，等待队列仍由该层管理。
  WriteBlockImageDispatch *dispatch;
  // 保存回调目标，刷写期间不持有分发层的状态锁。
  explicit C_BlockedWrites(WriteBlockImageDispatch *dispatch)
    : dispatch(dispatch) {
  }

  // 将刷写返回码交给分发层，由它决定如何通知等待者。
  void finish(int r) override {
    dispatch->handle_blocked_writes(r);
  }
};

// 为每个镜像单独维护阻塞状态，用实例地址区分同名的锁。
template <typename I>
WriteBlockImageDispatch<I>::WriteBlockImageDispatch(I* image_ctx)
  : m_image_ctx(image_ctx),
    m_lock(ceph::make_shared_mutex(
      util::unique_lock_name("librbd::io::WriteBlockImageDispatch::m_lock",
                             this))) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 5) << "ictx=" << image_ctx << dendl;
}

// 镜像分发器在关闭各层前已发起异步操作排空，本层直接确认关闭。
template <typename I>
void WriteBlockImageDispatch<I>::shut_down(Context* on_finish) {
  on_finish->complete(0);
}

// 用栈上的条件变量把阻塞申请转换为同步等待。
template <typename I>
int WriteBlockImageDispatch<I>::block_writes() {
  C_SaferCond cond_ctx;
  // 与异步调用共用同一份计数和刷写逻辑。
  block_writes(&cond_ctx);
  // 等通知到达再离开作用域，返回时仍需调用方配对解除阻塞。
  return cond_ctx.wait();
}

// 先挡住新写，再根据已放行的请求数决定由谁发起刷写。
template <typename I>
void WriteBlockImageDispatch<I>::block_writes(Context *on_blocked) {
  // 调用方先持有镜像的 owner_lock，本层随后才获取自己的状态锁。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx->owner_lock));
  auto cct = m_image_ctx->cct;

  // ensure owner lock is not held after block_writes completes
  // 原回调转入镜像操作队列，避免沿当前持锁的调用栈直接执行。
  on_blocked = util::create_async_context_callback(
    *m_image_ctx, on_blocked);

  {
    // 与放行和完成路径互斥，确保先前通过的写都能在下面的检查中被计入。
    std::unique_lock locker{m_lock};
    // 每个申请独占一份计数，刷写回调即使报错也不会自动减回。
    ++m_write_blockers;
    ldout(cct, 5) << m_image_ctx << ", "
                  << "num=" << m_write_blockers << dendl;
    // 旧写尚未结束或已有申请在等共享刷写时，新申请加入同一批。
    if (!m_write_blocker_contexts.empty() || m_in_flight_writes > 0) {
      ldout(cct, 5) << "waiting for in-flight writes to complete: "
                    << "in_flight_writes=" << m_in_flight_writes << dendl;
      // 即使在途数已归零，队列也会一直保留到共享刷写的回调取走它。
      m_write_blocker_contexts.push_back(on_blocked);
      return;
    }
  }

  // 无需等待旧写时在锁外单独刷写，结果直接传给本次申请，包括负错误码。
  flush_io(on_blocked);
};

// 撤销一次暂停请求，只有最后一个调用方退出才恢复分发。
template <typename I>
void WriteBlockImageDispatch<I>::unblock_writes() {
  auto cct = m_image_ctx->cct;

  Contexts waiter_contexts;
  Contexts dispatch_contexts;
  {
    // 递减和移出两组回调必须一起完成，避免并发登记的回调被遗漏。
    std::unique_lock locker{m_lock};
    // 多余的解除会使无符号计数下溢。
    ceph_assert(m_write_blockers > 0);
    --m_write_blockers;

    ldout(cct, 5) << m_image_ctx << ", "
                  << "num=" << m_write_blockers << dendl;
    // 尚有其他申请时保留两组队列，本次锁外循环均为空。
    if (m_write_blockers == 0) {
      // 取走这一轮的等待者和挂起请求，回调重入时可使用已清空的成员队列。
      std::swap(waiter_contexts, m_unblocked_write_waiter_contexts);
      std::swap(dispatch_contexts, m_on_dispatches);
    }
  }

  // 先在锁外通知观察者，迁移请求被唤醒后会再次检查阻塞状态。
  for (auto ctx : waiter_contexts) {
    ctx->complete(0);
  }

  // 再逐个触发重新分发，零仅表示可以重试，原写请求尚未完成。
  for (auto ctx : dispatch_contexts) {
    ctx->complete(0);
  }
}

// 等待一次解阻通知，不为调用方预留后续写入机会。
template <typename I>
void WriteBlockImageDispatch<I>::wait_on_writes_unblocked(
    Context *on_unblocked) {
  // 调用方在镜像所有者锁下登记，实际阻塞状态仍由本层锁保护。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx->owner_lock));
  auto cct = m_image_ctx->cct;

  {
    // 将复查与入队放在同一临界区，避免错过并发的最后一次解阻。
    std::unique_lock locker{m_lock};
    ldout(cct, 20) << m_image_ctx << ", "
                   << "write_blockers=" << m_write_blockers << dendl;
    // 已有等待者或仍有阻塞申请时，交给解除路径成批通知。
    if (!m_unblocked_write_waiter_contexts.empty() || m_write_blockers > 0) {
      m_unblocked_write_waiter_contexts.push_back(on_unblocked);
      return;
    }
  }

  // 从外部查询到此处可能已经解阻，释放本层锁后直接回调。
  on_unblocked->complete(0);
}

// 普通写在本层只判断能否继续分发，原始区间和数据留在请求中。
template <typename I>
bool WriteBlockImageDispatch<I>::write(
    AioCompletion* aio_comp, Extents &&image_extents, bufferlist &&bl,
    int op_flags, const ZTracer::Trace &parent_trace,
    uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
    DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "tid=" << tid << dendl;

  // 传入分发和完成两条回调，分别用于挂起重试和放行后记账。
  return process_io(tid, dispatch_result, on_finish, on_dispatched);
}

// 丢弃请求与普通写共用阻塞判断，按字节指定的丢弃粒度留给下层处理。
template <typename I>
bool WriteBlockImageDispatch<I>::discard(
    AioCompletion* aio_comp, Extents &&image_extents,
    uint32_t discard_granularity_bytes, const ZTracer::Trace &parent_trace,
    uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
    DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "tid=" << tid << dendl;

  return process_io(tid, dispatch_result, on_finish, on_dispatched);
}

// 整笔重复写只检查一次阻塞状态，本层不展开写入模式。
template <typename I>
bool WriteBlockImageDispatch<I>::write_same(
    AioCompletion* aio_comp, Extents &&image_extents, bufferlist &&bl,
    int op_flags, const ZTracer::Trace &parent_trace,
    uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
    DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "tid=" << tid << dendl;

  return process_io(tid, dispatch_result, on_finish, on_dispatched);
}

// 在比较前就检查阻塞状态，挂起期间不会填写不匹配位置。
template <typename I>
bool WriteBlockImageDispatch<I>::compare_and_write(
    AioCompletion* aio_comp, Extents &&image_extents,
    bufferlist &&cmp_bl, bufferlist &&bl, uint64_t *mismatch_offset,
    int op_flags, const ZTracer::Trace &parent_trace,
    uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
    DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "tid=" << tid << dendl;

  return process_io(tid, dispatch_result, on_finish, on_dispatched);
}

// 按来源区分需要与写一起等待的用户刷写和可直接下发的内部刷写。
template <typename I>
bool WriteBlockImageDispatch<I>::flush(
    AioCompletion* aio_comp, FlushSource flush_source,
    const ZTracer::Trace &parent_trace, uint64_t tid,
    std::atomic<uint32_t>* image_dispatch_flags,
    DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "tid=" << tid << dendl;

  // 内部刷写不占在途写计数，返回假让分发器继续向下查找。
  if (flush_source != FLUSH_SOURCE_USER) {
    return false;
  }

  // 已放行的用户刷写也必须结束，阻塞申请才能进入后续刷写阶段。
  return process_io(tid, dispatch_result, on_finish, on_dispatched);
}

// 每笔已放行请求在完成链中归还一次计数，原请求失败也要归还。
template <typename I>
void WriteBlockImageDispatch<I>::handle_finished(int r, uint64_t tid) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "r=" << r << ", tid=" << tid << dendl;

  // 和阻塞登记共用一把锁，只有把在途数减到零的线程负责接续刷写。
  std::unique_lock locker{m_lock};
  ceph_assert(m_in_flight_writes > 0);
  --m_in_flight_writes;

  bool writes_blocked = false;
  // 无人要求暂停时，即使最后一笔写结束也不用额外刷写。
  if (m_write_blockers > 0 && m_in_flight_writes == 0) {
    ldout(cct, 10) << "flushing all in-flight IO for blocked writes" << dendl;
    writes_blocked = true;
  }
  // 只带出是否需要刷写的决定，避免下发和回调重入时再取同一把锁。
  locker.unlock();

  if (writes_blocked) {
    // 此时旧写已排空，等待者仍需等这次内部刷写回调才会收到通知。
    flush_io(new C_BlockedWrites(this));
  }
}

// 在同一临界区决定挂起还是计入在途，阻塞申请不会漏掉刚放行的请求。
template <typename I>
bool WriteBlockImageDispatch<I>::process_io(
    uint64_t tid, DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  std::unique_lock locker{m_lock};
  // 仍有阻塞申请或已有请求排队时，新请求也排到队尾。
  if (m_write_blockers > 0 || !m_on_dispatches.empty()) {
    // 重启时分发器会回退层号再查找，若期间再次阻塞，仍会在本层挂起。
    *dispatch_result = DISPATCH_RESULT_RESTART;
    // 只保存重新分发的入口，尚未放行的请求不参与本轮排空。
    m_on_dispatches.push_back(on_dispatched);
    // 告知分发器暂停遍历，等待解除路径完成该回调。
    return true;
  }

  // 在交给下层之前记账，按请求计数，与区间长度无关。
  ++m_in_flight_writes;
  // 按值保存原完成回调，替换后仍能接回先前的完成链。
  *on_finish = new LambdaContext([this, tid, on_finish=*on_finish](int r) {
      // 先归还计数并按需发起刷写，原请求无需等待这次额外刷写结束。
      handle_finished(r, tid);
      // 原写的结果原样传递，与阻塞申请收到的刷写结果分开。
      on_finish->complete(r);
    });
  // 本层已挂好完成回调，当前分发继续向下执行。
  return false;
}

// 在旧写排空后提交独立的镜像刷写请求。
template <typename I>
void WriteBlockImageDispatch<I>::flush_io(Context* on_finish) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 10) << dendl;

  // ensure that all in-flight IO is flushed
  // 创建并启动刷写的完成对象，由它把返回值交给单个申请或整批通知回调。
  auto aio_comp = AioCompletion::create_and_start(
    on_finish, util::get_image_ctx(m_image_ctx), librbd::io::AIO_TYPE_FLUSH);
  // 将写阻塞层标为已走过的层，从其后继续分发，并保留内部刷写来源。
  auto req = ImageDispatchSpec::create_flush(
    *m_image_ctx, IMAGE_DISPATCH_LAYER_WRITE_BLOCK, aio_comp,
    FLUSH_SOURCE_WRITE_BLOCK, {});
  // 到达 ImageFlushRequest 后还要等待先前的异步操作，再向对象层发送刷写。
  req->send();
}

// 收到共享刷写的完成事件后通知整批申请者，阻塞计数保持不变。
template <typename I>
void WriteBlockImageDispatch<I>::handle_blocked_writes(int r) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 10) << dendl;

  Contexts write_blocker_contexts;
  {
    std::unique_lock locker{m_lock};
    // 锁内取走截至此刻加入的申请，后来的申请会重新判断是否单独刷写。
    std::swap(write_blocker_contexts, m_write_blocker_contexts);
  }

  // 逐一在锁外触发异步通知，即使此次刷写返回负值，这条路径也统一传零。
  for (auto ctx : write_blocker_contexts) {
    ctx->complete(0);
  }
}

} // namespace io
} // namespace librbd

// 为实际镜像分发器生成使用 ImageCtx 的实现。
template class librbd::io::WriteBlockImageDispatch<librbd::ImageCtx>;
