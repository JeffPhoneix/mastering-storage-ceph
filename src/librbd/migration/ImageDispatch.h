// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MIGRATION_IMAGE_DISPATCH_H
#define CEPH_LIBRBD_MIGRATION_IMAGE_DISPATCH_H

#include "librbd/io/ImageDispatchInterface.h"
#include <memory>

struct Context;

namespace librbd {

struct ImageCtx;

namespace migration {

struct FormatInterface;

// 在源镜像上拦截写入并把外部格式读取转交给格式层。
template <typename ImageCtxT>
class ImageDispatch : public io::ImageDispatchInterface {
public:
  // 创建供镜像分派器注册的实例，同时接收格式所有权。
  static ImageDispatch* create(ImageCtxT* image_ctx,
                               std::unique_ptr<FormatInterface> source) {
    return new ImageDispatch(image_ctx, std::move(source));
  }

  // 原生镜像允许传入空格式指针。
  ImageDispatch(ImageCtxT* image_ctx, std::unique_ptr<FormatInterface> source);

  // 本层没有等待中的独立关闭步骤。
  void shut_down(Context* on_finish) override;

  // 用迁移层标识将拦截点放在核心分派之前。
  io::ImageDispatchLayer get_dispatch_layer() const override {
    return io::IMAGE_DISPATCH_LAYER_MIGRATION;
  }

  // 返回假表示由后续层读取，返回真时本层已安排完成。
  bool read(
      io::AioCompletion* aio_comp, io::Extents &&image_extents,
      io::ReadResult &&read_result, IOContext io_context, int op_flags,
      int read_flags, const ZTracer::Trace &parent_trace, uint64_t tid,
      std::atomic<uint32_t>* image_dispatch_flags,
      io::DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;
  // 普通写入按只读源拒绝。
  bool write(
      io::AioCompletion* aio_comp, io::Extents &&image_extents, bufferlist &&bl,
      int op_flags, const ZTracer::Trace &parent_trace,
      uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
      io::DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;
  // 丢弃会改变源区间，同样禁止下发。
  bool discard(
      io::AioCompletion* aio_comp, io::Extents &&image_extents,
      uint32_t discard_granularity_bytes, const ZTracer::Trace &parent_trace,
      uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
      io::DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;
  // 重复写入不能绕过只读限制。
  bool write_same(
      io::AioCompletion* aio_comp, io::Extents &&image_extents, bufferlist &&bl,
      int op_flags, const ZTracer::Trace &parent_trace,
      uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
      io::DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;
  // 比较写也直接失败，不产生比较偏移。
  bool compare_and_write(
      io::AioCompletion* aio_comp, io::Extents &&image_extents,
      bufferlist &&cmp_bl, bufferlist &&bl, uint64_t *mismatch_offset,
      int op_flags, const ZTracer::Trace &parent_trace,
      uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
      io::DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;
  // 源端无待刷写入，直接结束刷新请求。
  bool flush(
      io::AioCompletion* aio_comp, io::FlushSource flush_source,
      const ZTracer::Trace &parent_trace, uint64_t tid,
      std::atomic<uint32_t>* image_dispatch_flags,
      io::DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;

  // 将指定快照和区间交给外部格式查询差异，原生请求继续下传。
  bool list_snaps(
      io::AioCompletion* aio_comp, io::Extents&& image_extents,
      io::SnapIds&& snap_ids, int list_snaps_flags,
      io::SnapshotDelta* snapshot_delta, const ZTracer::Trace &parent_trace,
      uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
      io::DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;

  // 本层不接管缓存失效，让后续层决定如何处理。
  bool invalidate_cache(Context* on_finish) override {
    return false;
  }

private:
  // 借用源镜像的布局及加密参数，生命周期由镜像分派器约束。
  ImageCtxT* m_image_ctx;

  // empty (nullptr) for native format
  // 独占外部格式对象，随分派实例销毁。
  std::unique_ptr<FormatInterface> m_format;

  // 同时标记停止分派和异步失败，防止请求继续下传。
  void fail_io(int r, io::AioCompletion* aio_comp,
               io::DispatchResult* dispatch_result);

};

} // namespace migration
} // namespace librbd

extern template class librbd::migration::ImageDispatch<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_MIGRATION_IMAGE_DISPATCH_H
