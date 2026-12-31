// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_WRITELOG_IMAGE_DISPATCH_H
#define CEPH_LIBRBD_WRITELOG_IMAGE_DISPATCH_H

#include "librbd/io/ImageDispatchInterface.h"
#include "include/int_types.h"
#include "include/buffer.h"
#include "common/zipkin_trace.h"
#include "librbd/io/ReadResult.h"
#include "librbd/io/Types.h"
#include "librbd/plugin/Api.h"

struct Context;

namespace librbd {

struct ImageCtx;

namespace cache {

namespace pwl { template <typename> class AbstractWriteLog; }

// 在镜像区间拆成对象之前接管持久写日志支持的操作。
template <typename ImageCtxT>
class WriteLogImageDispatch : public io::ImageDispatchInterface {
public:
  // 初始化请求提供已就绪的写日志和用于接回镜像完成链的插件接口。
  WriteLogImageDispatch(ImageCtxT* image_ctx,
                        pwl::AbstractWriteLog<ImageCtx> *image_cache,
			plugin::Api<ImageCtxT>& plugin_api) :
    m_image_ctx(image_ctx), m_image_cache(image_cache),
    m_plugin_api(plugin_api) {
  }

  // 回写器以同一层号为起点，分派器会跳过本层。
  io::ImageDispatchLayer get_dispatch_layer() const override {
    return io::IMAGE_DISPATCH_LAYER_WRITEBACK_CACHE;
  }

  // 异步关闭日志，完成后本层不再持有缓存指针。
  void shut_down(Context* on_finish) override;

  // 仅接管当前版本的数据区读，快照读继续下发。
  bool read(
      io::AioCompletion* aio_comp, io::Extents &&image_extents,
      io::ReadResult &&read_result, IOContext io_context,
      int op_flags, int read_flags,
      const ZTracer::Trace &parent_trace, uint64_t tid,
      std::atomic<uint32_t>* image_dispatch_flags,
      io::DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;
    // 将整批数据区写合成一个缓存子请求。
    bool write(
      io::AioCompletion* aio_comp, io::Extents &&image_extents, bufferlist &&bl,
      int op_flags, const ZTracer::Trace &parent_trace,
      uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
      io::DispatchResult* dispatch_result,
      Context** on_finish, Context* on_dispatched) override;
  // 每个丢弃区间单独完成，由镜像完成对象汇总。
  bool discard(
      io::AioCompletion* aio_comp, io::Extents &&image_extents,
      uint32_t discard_granularity_bytes, const ZTracer::Trace &parent_trace,
      uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
      io::DispatchResult* dispatch_result,
      Context** on_finish, Context* on_dispatched) override;
  // 以各段目标长度向日志提交重复写。
  bool write_same(
      io::AioCompletion* aio_comp, io::Extents &&image_extents, bufferlist &&bl,
      int op_flags, const ZTracer::Trace &parent_trace,
      uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
      io::DispatchResult* dispatch_result,
      Context** on_finish, Context* on_dispatched) override;
  // 将比较输入、替换数据和不匹配位置一起交给写日志。
  bool compare_and_write(
      io::AioCompletion* aio_comp, io::Extents &&image_extents,
      bufferlist &&cmp_bl, bufferlist &&bl, uint64_t *mismatch_offset,
      int op_flags, const ZTracer::Trace &parent_trace,
      uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
      io::DispatchResult* dispatch_result,
      Context** on_finish, Context* on_dispatched) override;
  // 按刷新来源交由缓存选择同步路径。
  bool flush(
      io::AioCompletion* aio_comp, io::FlushSource flush_source,
      const ZTracer::Trace &parent_trace, uint64_t tid,
      std::atomic<uint32_t>* image_dispatch_flags,
      io::DispatchResult* dispatch_result,
      Context** on_finish, Context* on_dispatched) override;
  // 快照差异查询留给后续镜像分派层。
  bool list_snaps(
    io::AioCompletion* aio_comp, io::Extents&& image_extents,
    io::SnapIds&& snap_ids, int list_snaps_flags,
    io::SnapshotDelta* snapshot_delta,
    const ZTracer::Trace &parent_trace, uint64_t tid,
    std::atomic<uint32_t>* image_dispatch_flags,
    io::DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) override;

  // 接管失效请求后由日志完成通知。
  bool invalidate_cache(Context* on_finish) override;

private:
  // 关闭请求需要原镜像上下文来更新缓存状态。
  ImageCtxT* m_image_ctx;
  // 当前注册层关联的日志实例，关闭回调清空此指针。
  pwl::AbstractWriteLog<ImageCtx> *m_image_cache;
  // 借用插件接口来登记在途操作并生成匹配的子请求回调。
  plugin::Api<ImageCtxT>& m_plugin_api;

  // 返回真表示总长度为零，已按零个子请求收尾。
  bool preprocess_length(
      io::AioCompletion* aio_comp, io::Extents &image_extents) const;
};

} // namespace cache
} // namespace librbd

extern template class librbd::cache::WriteLogImageDispatch<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_WRITELOG_IMAGE_DISPATCH_H
