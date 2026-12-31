// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IO_QUEUE_IMAGE_DISPATCH_H
#define CEPH_LIBRBD_IO_QUEUE_IMAGE_DISPATCH_H

#include "librbd/io/ImageDispatchInterface.h"
#include "include/int_types.h"
#include "include/buffer.h"
#include "common/zipkin_trace.h"
#include "common/Throttle.h"
#include "librbd/io/ReadResult.h"
#include "librbd/io/Types.h"
#include <list>
#include <set>

struct Context;

namespace librbd {

struct ImageCtx;

namespace io {

struct AioCompletion;
template <typename> class FlushTracker;

// 队列层可把镜像请求移交给异步执行器，并让冲刷等待先前移交的写。
template <typename ImageCtxT>
class QueueImageDispatch : public ImageDispatchInterface {
public:
  // 借用镜像上下文，为本层单独维护在途写记录。
  QueueImageDispatch(ImageCtxT* image_ctx);
  // 释放本层创建的冲刷跟踪器。
  ~QueueImageDispatch();

  // 从 API 起点进入时，排队发生在限速之前。
  ImageDispatchLayer get_dispatch_layer() const override {
    return IMAGE_DISPATCH_LAYER_QUEUE;
  }

  // 唤醒仍等在本层的冲刷后通知关闭方。
  void shut_down(Context* on_finish) override;

  // 读可以换线程继续，但不延迟后续冲刷。
  bool read(
      AioCompletion* aio_comp, Extents &&image_extents,
      ReadResult &&read_result, IOContext io_context, int op_flags,
      int read_flags, const ZTracer::Trace &parent_trace, uint64_t tid,
      std::atomic<uint32_t>* image_dispatch_flags,
      DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;
  // 写入队时保留原始数据和最终完成链。
  bool write(
      AioCompletion* aio_comp, Extents &&image_extents, bufferlist &&bl,
      int op_flags, const ZTracer::Trace &parent_trace,
      uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
      DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;
  // 丢弃会改变可见数据，按写请求跟踪。
  bool discard(
      AioCompletion* aio_comp, Extents &&image_extents,
      uint32_t discard_granularity_bytes, const ZTracer::Trace &parent_trace,
      uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
      DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;
  // 重复写只排队一次，模式展开留给下层。
  bool write_same(
      AioCompletion* aio_comp, Extents &&image_extents, bufferlist &&bl,
      int op_flags, const ZTracer::Trace &parent_trace,
      uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
      DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;
  // 比较和写入作为同一笔修改一起移交。
  bool compare_and_write(
      AioCompletion* aio_comp, Extents &&image_extents,
      bufferlist &&cmp_bl, bufferlist &&bl, uint64_t *mismatch_offset,
      int op_flags, const ZTracer::Trace &parent_trace,
      uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
      DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;
  // 先等本层登记的早期修改结束，再让下层执行冲刷。
  bool flush(
      AioCompletion* aio_comp, FlushSource flush_source,
      const ZTracer::Trace &parent_trace, uint64_t tid,
      std::atomic<uint32_t>* image_dispatch_flags,
      DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;

  // 快照差异查询由调度器直接交给后续层。
  bool list_snaps(
      AioCompletion* aio_comp, Extents&& image_extents, SnapIds&& snap_ids,
      int list_snaps_flags, SnapshotDelta* snapshot_delta,
      const ZTracer::Trace &parent_trace, uint64_t tid,
      std::atomic<uint32_t>* image_dispatch_flags,
      DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override {
    return false;
  }

  // 本层不持有数据缓存，跳过失效通知。
  bool invalidate_cache(Context* on_finish) override {
    return false;
  }

private:
  // 从所属镜像读取排队开关并取得执行器。
  ImageCtxT* m_image_ctx;

  // 用镜像请求编号查找本层分配的冲刷顺序号。
  FlushTracker<ImageCtxT>* m_flush_tracker;

  // 最终回调无论成功失败都要注销在途写。
  void handle_finished(int r, uint64_t tid);

  // 返回真表示本层已负责恢复调度，调用方应停止当前遍历。
  bool enqueue(bool read_op, uint64_t tid, DispatchResult* dispatch_result,
               Context** on_finish, Context* on_dispatched);

};

} // namespace io
} // namespace librbd

extern template class librbd::io::QueueImageDispatch<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_IO_QUEUE_IMAGE_DISPATCH_H
