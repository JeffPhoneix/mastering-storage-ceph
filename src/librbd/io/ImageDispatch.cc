// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/io/ImageDispatch.h"
#include "common/dout.h"
#include "librbd/ImageCtx.h"
#include "librbd/io/AioCompletion.h"
#include "librbd/io/ImageRequest.h"
#include "librbd/io/ObjectDispatcherInterface.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::io::ImageDispatch: " << this << " " \
                           << __func__ << ": "

namespace librbd {
namespace io {

namespace {

// 在开始分段前确保整笔请求已有镜像在途节点。
void start_in_flight_io(AioCompletion* aio_comp) {
  // TODO remove AsyncOperation from AioCompletion
  // 内部调用者可能已提前登记，不能把同一节点插入两次。
  if (!aio_comp->async_op.started()) {
    // 尚未挂链的操作从这里开始参与镜像刷新排序。
    aio_comp->start_op();
  }
}

// 还原规格中保存的区域，其他调度标志不影响坐标选择。
ImageArea get_area(const std::atomic<uint32_t>* image_dispatch_flags) {
  return (*image_dispatch_flags & IMAGE_DISPATCH_FLAG_CRYPTO_HEADER ?
      ImageArea::CRYPTO_HEADER : ImageArea::DATA);
}

} // anonymous namespace

// 核心层没有独立队列需要排空，直接交还关闭回调。
template <typename I>
void ImageDispatch<I>::shut_down(Context* on_finish) {
  on_finish->complete(0);
}

// 接手镜像读并将读取目标移交给分段路径。
template <typename I>
bool ImageDispatch<I>::read(
    AioCompletion* aio_comp, Extents &&image_extents, ReadResult &&read_result,
    IOContext io_context, int op_flags, int read_flags,
    const ZTracer::Trace &parent_trace, uint64_t tid,
    std::atomic<uint32_t>* image_dispatch_flags,
    DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  // 按区域解释后续条带映射使用的镜像偏移。
  auto area = get_area(image_dispatch_flags);
  ldout(cct, 20) << "image_extents=" << image_extents
                 << " area=" << area << dendl;

  // 读结果组装和回调结束前保持在途登记。
  start_in_flight_io(aio_comp);

  // 先标记镜像调度终态，实际读结果仍由对象回报汇总。
  *dispatch_result = DISPATCH_RESULT_COMPLETE;
  // 下层按条带映射对象并预登记回报数，缓存命中也按原缓冲区位置汇入读结果。
  ImageRequest<I>::aio_read(m_image_ctx, aio_comp, std::move(image_extents),
                            area, std::move(read_result), io_context, op_flags,
                            read_flags, parent_trace);
  // 返回已接手，调度器不能再向后查找。
  return true;
}

// 把普通写的区间和输入链交给镜像写请求。
template <typename I>
bool ImageDispatch<I>::write(
    AioCompletion* aio_comp, Extents &&image_extents, bufferlist &&bl,
    int op_flags, const ZTracer::Trace &parent_trace,
    uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
    DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  // 区分数据区与加密头区的写入地址。
  auto area = get_area(image_dispatch_flags);
  ldout(cct, 20) << "image_extents=" << image_extents
                 << " area=" << area << dendl;

  // 在写入分拆前为整笔请求建立刷新顺序。
  start_in_flight_io(aio_comp);

  // 完成链回到规格时应释放它，不能重新发送写入。
  *dispatch_result = DISPATCH_RESULT_COMPLETE;
  // 写请求在分段后取得最新写快照上下文，再按对象取出输入片段交给对象调度器。
  ImageRequest<I>::aio_write(m_image_ctx, aio_comp, std::move(image_extents),
                             area, std::move(bl), op_flags, parent_trace);
  // 写请求已接手，布尔值不表示写入成功。
  return true;
}

// 将区域和丢弃粒度一起交给镜像丢弃请求。
template <typename I>
bool ImageDispatch<I>::discard(
    AioCompletion* aio_comp, Extents &&image_extents,
    uint32_t discard_granularity_bytes, const ZTracer::Trace &parent_trace,
    uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
    DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  // 选定丢弃区间所用的坐标空间。
  auto area = get_area(image_dispatch_flags);
  ldout(cct, 20) << "image_extents=" << image_extents
                 << " area=" << area << dendl;

  // 即使后续修剪掉所有范围也按整笔操作登记。
  start_in_flight_io(aio_comp);

  // 结束镜像层遍历，等待丢弃请求回报。
  *dispatch_result = DISPATCH_RESULT_COMPLETE;
  // 下层先映射对象，再按字节粒度修剪可丢弃范围。
  ImageRequest<I>::aio_discard(m_image_ctx, aio_comp, std::move(image_extents),
                               area, discard_granularity_bytes, parent_trace);
  // 后续完成由汇总对象驱动。
  return true;
}

// 将重复模式保持到对象映射阶段。
template <typename I>
bool ImageDispatch<I>::write_same(
    AioCompletion* aio_comp, Extents &&image_extents, bufferlist &&bl,
    int op_flags, const ZTracer::Trace &parent_trace,
    uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
    DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  // 确定重复填充的目标区域。
  auto area = get_area(image_dispatch_flags);
  ldout(cct, 20) << "image_extents=" << image_extents
                 << " area=" << area << dendl;

  // 以整笔重复写参与在途排序。
  start_in_flight_io(aio_comp);

  // 标明本层为最后接手者，防止回调时重复填充。
  *dispatch_result = DISPATCH_RESULT_COMPLETE;
  // 下层根据分段能否直接复用模式选择对象写法。
  ImageRequest<I>::aio_writesame(m_image_ctx, aio_comp,
                                 std::move(image_extents), area, std::move(bl),
                                 op_flags, parent_trace);
  // 接手后无需遍历其余镜像层。
  return true;
}

// 将比较数据、替换数据和失配位置作为一次操作传下。
template <typename I>
bool ImageDispatch<I>::compare_and_write(
    AioCompletion* aio_comp, Extents &&image_extents,
    bufferlist &&cmp_bl, bufferlist &&bl, uint64_t *mismatch_offset,
    int op_flags, const ZTracer::Trace &parent_trace,
    uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
    DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  // 确定比较与替换共用的地址区域。
  auto area = get_area(image_dispatch_flags);
  ldout(cct, 20) << "image_extents=" << image_extents
                 << " area=" << area << dendl;

  // 在对象范围合法性检查前登记整笔比较写。
  start_in_flight_io(aio_comp);

  // 即使下层拒绝跨条带请求，完成链也应走终态。
  *dispatch_result = DISPATCH_RESULT_COMPLETE;
  // 镜像请求检查单对象及条带单元限制，再构造对象比较写。
  ImageRequest<I>::aio_compare_and_write(m_image_ctx, aio_comp,
                                         std::move(image_extents), area,
                                         std::move(cmp_bl), std::move(bl),
                                         mismatch_offset, op_flags,
                                         parent_trace);
  // 布尔值只确认已移交，失配通过完成对象报告。
  return true;
}

// 让刷新请求根据来源建立到对象层的等待顺序。
template <typename I>
bool ImageDispatch<I>::flush(
    AioCompletion* aio_comp, FlushSource flush_source,
    const ZTracer::Trace &parent_trace, uint64_t tid,
    std::atomic<uint32_t>* image_dispatch_flags,
    DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << dendl;

  // 本次刷新需要自己的节点来界定哪些操作更早。
  start_in_flight_io(aio_comp);

  // 镜像调度到此结束，刷新结果仍待对象层回报。
  *dispatch_result = DISPATCH_RESULT_COMPLETE;
  // 回写来源直接发对象刷新，其余来源先等更早的在途操作。
  ImageRequest<I>::aio_flush(m_image_ctx, aio_comp, flush_source, parent_trace);
  // 等待及后续发送均已由刷新请求接管。
  return true;
}

// 用镜像快照查询汇总不同对象的变化区间。
template <typename I>
bool ImageDispatch<I>::list_snaps(
    AioCompletion* aio_comp, Extents&& image_extents, SnapIds&& snap_ids,
    int list_snaps_flags, SnapshotDelta* snapshot_delta,
    const ZTracer::Trace &parent_trace, uint64_t tid,
    std::atomic<uint32_t>* image_dispatch_flags,
    DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  // 查询范围与快照差异映射须使用相同区域。
  auto area = get_area(image_dispatch_flags);
  ldout(cct, 20) << "image_extents=" << image_extents
                 << " area=" << area << dendl;

  // 在发出对象查询前跟踪整笔快照操作。
  start_in_flight_io(aio_comp);

  // 对象差异汇总后只需结束镜像调度。
  *dispatch_result = DISPATCH_RESULT_COMPLETE;
  // 将快照集合交给栈上请求，结果容器由调用者保留。
  ImageListSnapsRequest<I> req(*m_image_ctx, aio_comp, std::move(image_extents),
                               area, std::move(snap_ids), list_snaps_flags,
                               snapshot_delta, parent_trace);
  // 在栈对象退出前发起查询，异步结果由完成上下文接收。
  req.send();
  // 已启动查询，无需再次调用下一镜像层。
  return true;
}

// 由镜像核心层把缓存失效请求转入对象层遍历。
template <typename I>
bool ImageDispatch<I>::invalidate_cache(Context* on_finish) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << dendl;

  // 在共享所有权锁下发起失效，阻止发起期间所有权写侧切换。
  std::shared_lock owner_lock{m_image_ctx->owner_lock};
  // 将恢复回调转交对象调度器，当前函数返回即释放读锁。
  m_image_ctx->io_object_dispatcher->invalidate_cache(on_finish);
  // 返回真使镜像遍历器等待对象层回调。
  return true;
}

} // namespace io
} // namespace librbd

template class librbd::io::ImageDispatch<librbd::ImageCtx>;
