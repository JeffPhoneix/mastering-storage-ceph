// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/io/RefreshImageDispatch.h"
#include "common/dout.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include <map>

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::io::RefreshImageDispatch: " << this \
                           << " " << __func__ << ": "

namespace librbd {
namespace io {

// 保存需要检查刷新序号的镜像。
template <typename I>
RefreshImageDispatch<I>::RefreshImageDispatch(I* image_ctx)
  : m_image_ctx(image_ctx) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 5) << "ictx=" << image_ctx << dendl;
}

// 刷新由镜像状态机管理，本层可直接报告关闭完成。
template <typename I>
void RefreshImageDispatch<I>::shut_down(Context* on_finish) {
  on_finish->complete(0);
}

// 读开始前检查镜像元数据是否仍有效。
template <typename I>
bool RefreshImageDispatch<I>::read(
    AioCompletion* aio_comp, Extents &&image_extents, ReadResult &&read_result,
    IOContext io_context, int op_flags, int read_flags,
    const ZTracer::Trace &parent_trace, uint64_t tid,
    std::atomic<uint32_t>* image_dispatch_flags,
    DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "tid=" << tid << ", image_extents=" << image_extents
                 << dendl;

  // 若已交给刷新回调，当前遍历必须停下。
  if (needs_refresh(dispatch_result, on_dispatched)) {
    return true;
  }

  // 状态无需刷新时由原调度循环继续读。
  return false;
}

// 在交出写缓冲区前等待必要的刷新。
template <typename I>
bool RefreshImageDispatch<I>::write(
    AioCompletion* aio_comp, Extents &&image_extents, bufferlist &&bl,
    int op_flags, const ZTracer::Trace &parent_trace,
    uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
    DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "tid=" << tid << ", image_extents=" << image_extents
                 << dendl;

  // 状态机接管后保留整笔写请求。
  if (needs_refresh(dispatch_result, on_dispatched)) {
    return true;
  }

  // 无需等待时本层不消费写数据。
  return false;
}

// 对丢弃范围整体执行刷新检查。
template <typename I>
bool RefreshImageDispatch<I>::discard(
    AioCompletion* aio_comp, Extents &&image_extents,
    uint32_t discard_granularity_bytes, const ZTracer::Trace &parent_trace,
    uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
    DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "tid=" << tid << ", image_extents=" << image_extents
                 << dendl;

  // 刷新期间暂缓下层对丢弃范围的处理。
  if (needs_refresh(dispatch_result, on_dispatched)) {
    return true;
  }

  // 直接放行时原丢弃粒度保持不变。
  return false;
}

// 重复写也依赖镜像当前的元数据。
template <typename I>
bool RefreshImageDispatch<I>::write_same(
    AioCompletion* aio_comp, Extents &&image_extents, bufferlist &&bl,
    int op_flags, const ZTracer::Trace &parent_trace,
    uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
    DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "tid=" << tid << ", image_extents=" << image_extents
                 << dendl;

  // 等待刷新时无需在这里复制模式数据。
  if (needs_refresh(dispatch_result, on_dispatched)) {
    return true;
  }

  // 没有待刷新状态就继续分派重复写。
  return false;
}

// 让比较写整体通过刷新检查。
template <typename I>
bool RefreshImageDispatch<I>::compare_and_write(
    AioCompletion* aio_comp, Extents &&image_extents,
    bufferlist &&cmp_bl, bufferlist &&bl, uint64_t *mismatch_offset,
    int op_flags, const ZTracer::Trace &parent_trace,
    uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
    DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "tid=" << tid << ", image_extents=" << image_extents
                 << dendl;

  // 刷新未结束时不提前提交比较操作。
  if (needs_refresh(dispatch_result, on_dispatched)) {
    return true;
  }

  // 检查通过后比较结果仍由下层填入。
  return false;
}

// 冲刷可能来自刷新过程自身，需要先区分来源。
template <typename I>
bool RefreshImageDispatch<I>::flush(
    AioCompletion* aio_comp, FlushSource flush_source,
    const ZTracer::Trace &parent_trace, uint64_t tid,
    std::atomic<uint32_t>* image_dispatch_flags,
    DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "tid=" << tid << dendl;

  // The refresh state machine can initiate a flush and it can
  // enable the exclusive-lock which will also attempt to flush.
  // 刷新及指定跳过刷新的独占锁冲刷避免循环等待，关闭冲刷也直接放行。
  if (flush_source == FLUSH_SOURCE_REFRESH ||
      flush_source == FLUSH_SOURCE_EXCLUSIVE_LOCK_SKIP_REFRESH ||
      flush_source == FLUSH_SOURCE_SHUTDOWN) {
    return false;
  }

  // 其他来源仍需等状态机完成必要的更新。
  if (needs_refresh(dispatch_result, on_dispatched)) {
    return true;
  }

  // 无需刷新时继续向下执行冲刷。
  return false;
}

// 仅在刷新序号落后或已有待处理刷新时接管请求。
template <typename I>
bool RefreshImageDispatch<I>::needs_refresh(
    DispatchResult* dispatch_result, Context* on_dispatched) {
  auto cct = m_image_ctx->cct;

  // 状态机在自身锁内核对序号和待处理动作。
  if (m_image_ctx->state->is_refresh_required()) {
    ldout(cct, 15) << "on_dispatched=" << on_dispatched << dendl;

    // 先指定成功时越过本层，防止回调再次触发同一次检查。
    *dispatch_result = DISPATCH_RESULT_CONTINUE;
    // 刷新结果交给调度回调，负值经 ImageDispatchSpec 转入异步失败路径。
    m_image_ctx->state->refresh(on_dispatched);
    return true;
  }

  // 未注册回调，调用者仍负责推进请求。
  return false;
}

} // namespace io
} // namespace librbd

template class librbd::io::RefreshImageDispatch<librbd::ImageCtx>;
