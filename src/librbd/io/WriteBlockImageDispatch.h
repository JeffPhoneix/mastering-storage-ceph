// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IO_WRITE_BLOCK_IMAGE_DISPATCH_H
#define CEPH_LIBRBD_IO_WRITE_BLOCK_IMAGE_DISPATCH_H

#include "librbd/io/ImageDispatchInterface.h"
#include "include/int_types.h"
#include "include/buffer.h"
#include "common/ceph_mutex.h"
#include "common/zipkin_trace.h"
#include "common/Throttle.h"
#include "librbd/io/ReadResult.h"
#include "librbd/io/Types.h"

#include <list>
#include <shared_mutex> // for std::shared_lock

// 三类等待队列都用 Context 接收完成通知。
struct Context;

namespace librbd {

// 生产实例从镜像上下文取得所有者锁和操作队列。
struct ImageCtx;

namespace io {

// 镜像请求通过该完成对象串接各分发层的收尾回调。
struct AioCompletion;

// 在单个镜像的分发链上暂停新写，让快照等操作等到已放行的写结束并刷写。
template <typename ImageCtxT>
class WriteBlockImageDispatch : public ImageDispatchInterface {
public:
  // 由镜像分发器构造，借用其所属的镜像上下文。
  WriteBlockImageDispatch(ImageCtxT* image_ctx);

  // 注册和内部刷写都用此层号确定从哪里继续分发。
  ImageDispatchLayer get_dispatch_layer() const override {
    return IMAGE_DISPATCH_LAYER_WRITE_BLOCK;
  }

  // 关闭时立即通知上层，不在这里解除阻塞或清空等待队列。
  void shut_down(Context* on_finish) override;

  // 持有 owner_lock 申请一次阻塞，同步等待异步版本给出的结果。
  int block_writes();
  // 持有 owner_lock 登记阻塞，回调经操作队列执行，计数仍需显式释放。
  void block_writes(Context *on_blocked);
  // 每次只撤销一份阻塞，最后一次才通知等待者并重试挂起的请求。
  void unblock_writes();

  // 只查询有无阻塞申请，即使旧写尚未排空也可能返回真。
  inline bool writes_blocked() const {
    // 共享锁只保护本次读取，返回后其他线程仍可新增阻塞。
    std::shared_lock locker{m_lock};
    return (m_write_blockers > 0);
  }

  // 持有 owner_lock 等待阻塞解除，若已经解除则可能在返回前执行回调。
  void wait_on_writes_unblocked(Context *on_unblocked);

  // 读请求不占写计数，直接交给后续层。
  bool read(
      AioCompletion* aio_comp, Extents &&image_extents,
      ReadResult &&read_result, IOContext io_context, int op_flags,
      int read_flags, const ZTracer::Trace &parent_trace, uint64_t tid,
      std::atomic<uint32_t>* image_dispatch_flags,
      DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override {
    return false;
  }
  // 普通写若被挂起，分发器保留原请求以便重试。
  bool write(
      AioCompletion* aio_comp, Extents &&image_extents, bufferlist &&bl,
      int op_flags, const ZTracer::Trace &parent_trace,
      uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
      DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;
  // 丢弃区间会改变数据，与写入一起受阻塞控制。
  bool discard(
      AioCompletion* aio_comp, Extents &&image_extents,
      uint32_t discard_granularity_bytes, const ZTracer::Trace &parent_trace,
      uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
      DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;
  // 重复写入按整笔镜像请求计数，不按重复次数计数。
  bool write_same(
      AioCompletion* aio_comp, Extents &&image_extents, bufferlist &&bl,
      int op_flags, const ZTracer::Trace &parent_trace,
      uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
      DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;
  // 比较和写入整体等待放行，比较结果由后续层给出。
  bool compare_and_write(
      AioCompletion* aio_comp, Extents &&image_extents,
      bufferlist &&cmp_bl, bufferlist &&bl, uint64_t *mismatch_offset,
      int op_flags, const ZTracer::Trace &parent_trace,
      uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
      DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;
  // 只把用户刷写纳入写阻塞，内部刷写可以继续下发。
  bool flush(
      AioCompletion* aio_comp, FlushSource flush_source,
      const ZTracer::Trace &parent_trace, uint64_t tid,
      std::atomic<uint32_t>* image_dispatch_flags,
      DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;

  // 查询快照差异不修改镜像，写暂停期间仍可继续分发。
  bool list_snaps(
      AioCompletion* aio_comp, Extents&& image_extents, SnapIds&& snap_ids,
      int list_snaps_flags, SnapshotDelta* snapshot_delta,
      const ZTracer::Trace &parent_trace, uint64_t tid,
      std::atomic<uint32_t>* image_dispatch_flags,
      DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override {
    return false;
  }

private:
  // 最后一笔在途写触发刷写后，由此回调通知等待阻塞生效的调用方。
  struct C_BlockedWrites;

  // 按登记顺序保存回调指针，唤醒时整批移出锁的保护范围。
  typedef std::list<Context*> Contexts;

  // 借用镜像上下文，内部刷写仍走同一镜像的分发链。
  ImageCtxT* m_image_ctx;

  // 这把本地锁共同保护下方两个计数和三个队列，只有状态查询使用共享模式。
  mutable ceph::shared_mutex m_lock;
  // 尚未放行的请求各留一个分发回调，解阻后从本层重新判断。
  Contexts m_on_dispatches;

  // 尚未配对解除的阻塞申请数，零表示没有调用方要求暂停新写。
  uint32_t m_write_blockers = 0;
  // 等待同一次刷写完成的阻塞申请者，单独发起刷写的申请者不入队。
  Contexts m_write_blocker_contexts;
  // 等待阻塞计数归零的观察者，登记本身不增加阻塞计数。
  Contexts m_unblocked_write_waiter_contexts;
  // 已通过本层且尚未执行本层完成回调的请求数，包含用户刷写。
  uint64_t m_in_flight_writes = 0;

  // 成功和失败都归还一笔在途计数，必要时启动排空后的刷写。
  void handle_finished(int r, uint64_t tid);

  // 返回真表示已接管重试回调，返回假表示已串接完成回调并允许继续分发。
  bool process_io(uint64_t tid, DispatchResult* dispatch_result,
                  Context** on_finish, Context* on_dispatched);
  // 从本层之后发起内部刷写，完成时把结果交给指定回调。
  void flush_io(Context* on_finish);

  // 本层没有缓存需要失效，留给分发器继续遍历。
  bool invalidate_cache(Context* on_finish) override {
    return false;
  }

  // 共享刷写完成后统一以零通知排队的阻塞申请者，不转发刷写错误。
  void handle_blocked_writes(int r);

};

} // namespace io
} // namespace librbd

// 镜像上下文对应的模板实例由实现文件提供。
extern template class librbd::io::WriteBlockImageDispatch<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_IO_WRITE_BLOCK_IMAGE_DISPATCH_H
