// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_EXCLUSIVE_LOCK_IMAGE_DISPATCH_H
#define CEPH_LIBRBD_EXCLUSIVE_LOCK_IMAGE_DISPATCH_H

#include "librbd/io/ImageDispatchInterface.h"
#include "include/int_types.h"
#include "include/buffer.h"
#include "common/ceph_mutex.h"
#include "common/zipkin_trace.h"
#include "librbd/io/ReadResult.h"
#include "librbd/io/Types.h"
#include <atomic>
#include <list>
#include <unordered_set>

struct Context;

namespace librbd {

struct ImageCtx;

namespace io {
struct AioCompletion;
}

namespace exclusive_lock {

// 在镜像分派链上按读写方向拦截缺锁请求，并合并同一轮取锁等待者。
template <typename ImageCtxT>
class ImageDispatch : public io::ImageDispatchInterface {
public:
  // 由独占锁初始化路径创建，随后注册到该镜像的分派器。
  static ImageDispatch* create(ImageCtxT* image_ctx) {
    return new ImageDispatch(image_ctx);
  }
  // 销毁实例前应先完成分派层退出和等待队列移交。
  void destroy() {
    delete this;
  }

  // 绑定镜像并为本层的方向标志和队列建立独立互斥量。
  ImageDispatch(ImageCtxT* image_ctx);

  // 层号既用于注册和移除，也标识内部刷新从哪一层之后继续。
  io::ImageDispatchLayer get_dispatch_layer() const override {
    return io::IMAGE_DISPATCH_LAYER_EXCLUSIVE_LOCK;
  }

  // 先拦截指定方向，涉及写入时还要等下层刷新结束才回调。
  void set_require_lock(bool init_shutdown,
                        io::Direction direction, Context* on_finish);
  // 取消指定方向的取锁要求，已排队请求另由取锁回调唤醒。
  void unset_require_lock(io::Direction direction);

  // 退出时把仍在等待的请求交回分派器，再报告本层关闭完成。
  void shut_down(Context* on_finish) override;

  // 读请求只检查读方向，返回真表示本层已接管分派回调。
  bool read(
      io::AioCompletion* aio_comp, io::Extents &&image_extents,
      io::ReadResult &&read_result, IOContext io_context, int op_flags,
      int read_flags, const ZTracer::Trace &parent_trace, uint64_t tid,
      std::atomic<uint32_t>* image_dispatch_flags,
      io::DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;
  // 写入需要等待时保留原缓冲区，供重新分派使用。
  bool write(
      io::AioCompletion* aio_comp, io::Extents &&image_extents, bufferlist &&bl,
      int op_flags, const ZTracer::Trace &parent_trace,
      uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
      io::DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;
  // 丢弃会改变数据，按写方向检查，不在此层调整字节粒度。
  bool discard(
      io::AioCompletion* aio_comp, io::Extents &&image_extents,
      uint32_t discard_granularity_bytes, const ZTracer::Trace &parent_trace,
      uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
      io::DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;
  // 重复写入的整个范围共用一次写方向检查。
  bool write_same(
      io::AioCompletion* aio_comp, io::Extents &&image_extents, bufferlist &&bl,
      int op_flags, const ZTracer::Trace &parent_trace,
      uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
      io::DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;
  // 比较和写入作为整体等锁，失配位置留给下层填写。
  bool compare_and_write(
      io::AioCompletion* aio_comp, io::Extents &&image_extents,
      bufferlist &&cmp_bl, bufferlist &&bl, uint64_t *mismatch_offset,
      int op_flags, const ZTracer::Trace &parent_trace,
      uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
      io::DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;
  // 仅用户发起的刷新受写方向限制。
  bool flush(
      io::AioCompletion* aio_comp, io::FlushSource flush_source,
      const ZTracer::Trace &parent_trace, uint64_t tid,
      std::atomic<uint32_t>* image_dispatch_flags,
      io::DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;

  // 查询快照差异直接交给后续层，不在此处取锁。
  bool list_snaps(
      io::AioCompletion* aio_comp, io::Extents&& image_extents,
      io::SnapIds&& snap_ids, int list_snaps_flags,
      io::SnapshotDelta* snapshot_delta, const ZTracer::Trace &parent_trace,
      uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
      io::DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override {
    return false;
  }

  // 本层没有需要失效的数据缓存，交由其他层处理。
  bool invalidate_cache(Context* on_finish) override {
    return false;
  }

private:
  // 按到达顺序保存分派续体，便于单独取出首个失败请求。
  typedef std::list<Context*> Contexts;
  // 请求编号集合的类型别名，当前等待队列实际按回调指针识别请求。
  typedef std::unordered_set<uint64_t> Tids;

  // 借用注册本层的镜像，访问其锁策略和当前独占锁。
  ImageCtxT* m_image_ctx;
  // 共享读取方向标志，独占修改标志或等待队列。
  mutable ceph::shared_mutex m_lock;

  // 初始允许读通过，克隆读时复制等场景可单独限制读。
  bool m_require_lock_on_read = false;
  // 写方向也约束丢弃、比较写和用户刷新，初始不拦截。
  bool m_require_lock_on_write = false;

  // 等待本轮取锁结果的分派回调，队首承担普通取锁错误。
  Contexts m_on_dispatches;

  // 仅当整体状态在完全放行与至少限制一个方向之间切换时返回真。
  bool set_require_lock(io::Direction direction, bool enabled);

  // 调用者须持有本层互斥量，按请求方向读取对应标志。
  bool is_lock_required(bool read_op) const;

  // 返回真后由本层负责完成分派回调，返回假则由调用者继续下发。
  bool needs_exclusive_lock(bool read_op, uint64_t tid,
                            io::DispatchResult* dispatch_result,
                            Context* on_dispatched);

  // 取锁结束时分离失败请求，让其余请求重新检查当前限制。
  void handle_acquire_lock(int r);
};

} // namespace exclusiv_lock
} // namespace librbd

extern template class librbd::exclusive_lock::ImageDispatch<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_EXCLUSIVE_LOCK_IMAGE_DISPATCH_H
