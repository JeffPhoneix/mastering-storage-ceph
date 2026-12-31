// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IO_IMAGE_DISPATCH_INTERFACE_H
#define CEPH_LIBRBD_IO_IMAGE_DISPATCH_INTERFACE_H

#include "include/int_types.h"
#include "include/buffer.h"
#include "common/zipkin_trace.h"
#include "librbd/Types.h"
#include "librbd/io/ReadResult.h"
#include "librbd/io/Types.h"
#include <atomic>

struct Context;

namespace librbd {
namespace io {

struct AioCompletion;
struct ImageDispatchSpec;

// 每层返回真表示接手，返回假时须保留后继层仍需使用的参数。
// 中间层通过 on_dispatched 恢复遍历，可包装 on_finish 在整笔请求结束时撤销登记。
struct ImageDispatchInterface {
  // 用镜像层枚举确定该实现的访问顺序。
  typedef ImageDispatchLayer DispatchLayer;
  // 规格保存同一次镜像请求的可恢复状态。
  typedef ImageDispatchSpec DispatchSpec;

  // 调度器在关闭回调之后经接口指针释放具体层。
  virtual ~ImageDispatchInterface() {
  }

  // 返回注册键，恢复位置也按此编号推进。
  virtual ImageDispatchLayer get_dispatch_layer() const = 0;

  // 层调用退出后开始清理，结束时交回完成回调。
  virtual void shut_down(Context* on_finish) = 0;

  // 读入指定区域的字节范围，读视图和读专用标志独立传入。
  virtual bool read(
      AioCompletion* aio_comp, Extents &&image_extents,
      ReadResult &&read_result, IOContext io_context, int op_flags,
      int read_flags, const ZTracer::Trace &parent_trace, uint64_t tid,
      std::atomic<uint32_t>* image_dispatch_flags,
      DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) = 0;
  // 将与范围对应的写入数据交给本层，允许包装整笔完成链。
  virtual bool write(
      AioCompletion* aio_comp, Extents &&image_extents, bufferlist &&bl,
      int op_flags, const ZTracer::Trace &parent_trace,
      uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
      DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) = 0;
  // 按字节粒度丢弃指定范围，接手层需决定如何恢复。
  virtual bool discard(
      AioCompletion* aio_comp, Extents &&image_extents,
      uint32_t discard_granularity_bytes, const ZTracer::Trace &parent_trace,
      uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
      DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) = 0;
  // 按输入模式重复覆盖镜像区间。
  virtual bool write_same(
      AioCompletion* aio_comp, Extents &&image_extents, bufferlist &&bl,
      int op_flags, const ZTracer::Trace &parent_trace,
      uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
      DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) = 0;
  // 比较匹配时替换数据，失配时可回填镜像字节偏移。
  virtual bool compare_and_write(
      AioCompletion* aio_comp, Extents &&image_extents,
      bufferlist &&cmp_bl, bufferlist &&bl, uint64_t *mismatch_offset,
      int op_flags, const ZTracer::Trace &parent_trace,
      uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
      DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) = 0;
  // 按来源协调刷新等待，恢复回调与整笔完成回调分别传递。
  virtual bool flush(
      AioCompletion* aio_comp, FlushSource flush_source,
      const ZTracer::Trace &parent_trace, uint64_t tid,
      std::atomic<uint32_t>* image_dispatch_flags,
      DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) = 0;

  // 查询给定范围和快照集合，差异写入外部结果容器。
  virtual bool list_snaps(
      AioCompletion* aio_comp, Extents&& image_extents, SnapIds&& snap_ids,
      int list_snaps_flags, SnapshotDelta* snapshot_delta,
      const ZTracer::Trace &parent_trace, uint64_t tid,
      std::atomic<uint32_t>* image_dispatch_flags,
      DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) = 0;

  // 返回真时负责完成失效回调，返回假时遍历器直接跳过。
  virtual bool invalidate_cache(Context* on_finish) = 0;
};

} // namespace io
} // namespace librbd

#endif // CEPH_LIBRBD_IO_IMAGE_DISPATCH_INTERFACE_H
