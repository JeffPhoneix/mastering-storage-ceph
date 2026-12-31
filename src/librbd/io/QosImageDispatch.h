// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IO_QOS_IMAGE_DISPATCH_H
#define CEPH_LIBRBD_IO_QOS_IMAGE_DISPATCH_H

#include <list>
#include <memory>

#include "librbd/io/ImageDispatchInterface.h"
#include "include/int_types.h"
#include "include/buffer.h"
#include "common/zipkin_trace.h"
#include "common/Throttle.h"
#include "librbd/io/ReadResult.h"
#include "librbd/io/Types.h"

struct Context;

namespace librbd {

struct ImageCtx;

namespace io {

struct AioCompletion;
template <typename> class FlushTracker;

// 镜像层按操作次数和逻辑字节数限速，多只令牌桶可同时阻塞同一请求。
template <typename ImageCtxT>
class QosImageDispatch : public ImageDispatchInterface {
public:
  // 每只排队的桶携带同一笔请求的就绪位和续派回调。
  struct Tag {
    // 借用调度描述中的原子位图，允许定时回调与提交线程并发置位。
    std::atomic<uint32_t>* image_dispatch_flags;
    // 所有维度齐备后只需恢复一次镜像调度。
    Context* on_dispatched;

    // 复制两个指针供令牌到达时定位仍在等待的请求。
    Tag(std::atomic<uint32_t>* image_dispatch_flags, Context* on_dispatched)
      : image_dispatch_flags(image_dispatch_flags),
        on_dispatched(on_dispatched) {
    }
  };

  // 为镜像创建总量和分方向的令牌桶。
  QosImageDispatch(ImageCtxT* image_ctx);
  // 销毁本层持有的各只桶。
  ~QosImageDispatch() override;

  // 限速位于镜像排队之后、独占锁检查之前。
  ImageDispatchLayer get_dispatch_layer() const override {
    return IMAGE_DISPATCH_LAYER_QOS;
  }

  // 解除本层尚未满足的冲刷等待。
  void shut_down(Context* on_finish) override;

  // 设置令牌补充的最小调度间隔，单位为毫秒。
  void apply_qos_schedule_tick_min(uint64_t tick);
  // 为指定维度设置平均速率、突发速率和突发秒数。
  void apply_qos_limit(uint64_t flag, uint64_t limit, uint64_t burst,
                       uint64_t burst_seconds);
  // 按操作类型配置绕过限速的掩码。
  void apply_qos_exclude_ops(uint64_t exclude_ops);

  // 读请求可消耗总量和读方向的额度。
  bool read(
      AioCompletion* aio_comp, Extents &&image_extents,
      ReadResult &&read_result, IOContext io_context, int op_flags,
      int read_flags, const ZTracer::Trace &parent_trace, uint64_t tid,
      std::atomic<uint32_t>* image_dispatch_flags,
      DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;
  // 普通写按整笔镜像范围申请写额度。
  bool write(
      AioCompletion* aio_comp, Extents &&image_extents, bufferlist &&bl,
      int op_flags, const ZTracer::Trace &parent_trace,
      uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
      DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;
  // 丢弃即使没有数据载荷也可计入写带宽。
  bool discard(
      AioCompletion* aio_comp, Extents &&image_extents,
      uint32_t discard_granularity_bytes, const ZTracer::Trace &parent_trace,
      uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
      DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;
  // 重复写按覆盖长度计费，模式长度不参与计算。
  bool write_same(
      AioCompletion* aio_comp, Extents &&image_extents, bufferlist &&bl,
      int op_flags, const ZTracer::Trace &parent_trace,
      uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
      DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;
  // 比较写按一笔写申请额度。
  bool compare_and_write(
      AioCompletion* aio_comp, Extents &&image_extents,
      bufferlist &&cmp_bl, bufferlist &&bl, uint64_t *mismatch_offset,
      int op_flags, const ZTracer::Trace &parent_trace,
      uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
      DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;
  // 冲刷等待本层登记的修改完成，自身不申请令牌。
  bool flush(
      AioCompletion* aio_comp, FlushSource flush_source,
      const ZTracer::Trace &parent_trace, uint64_t tid,
      std::atomic<uint32_t>* image_dispatch_flags,
      DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;

  // 快照差异查询不参与这些读写额度的分配。
  bool list_snaps(
      AioCompletion* aio_comp, Extents&& image_extents, SnapIds&& snap_ids,
      int list_snaps_flags, SnapshotDelta* snapshot_delta,
      const ZTracer::Trace &parent_trace, uint64_t tid,
      std::atomic<uint32_t>* image_dispatch_flags,
      DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override {
    return false;
  }

  // 缓存失效无需取得本层令牌。
  bool invalidate_cache(Context* on_finish) override {
    return false;
  }

private:
  // 使用所属镜像的执行器恢复等待中的请求。
  ImageCtxT* m_image_ctx;

  // 每项将一个就绪位关联到独立分配的令牌桶。
  std::list<std::pair<uint64_t, TokenBucketThrottle*> > m_throttles;
  // 非零速率对应的桶置位，初始全部关闭。
  uint64_t m_qos_enabled_flag = 0;
  // 按操作类型排除请求，零表示不排除任何类型。
  uint64_t m_qos_exclude_ops = 0;

  // 独立跟踪进入限速流程的写，包含等待令牌的时间。
  std::unique_ptr<FlushTracker<ImageCtxT>> m_flush_tracker;

  // 写最终结束时按事务编号解除冲刷依赖。
  void handle_finished(int r, uint64_t tid);

  // 原子合并就绪位，返回合并后是否所有维度均已满足。
  bool set_throttle_flags(std::atomic<uint32_t>* image_dispatch_flags,
                          uint32_t flags);
  // 真表示仍有回调负责续派，假表示当前线程可以继续。
  bool needs_throttle(bool read_op, const Extents& image_extents, uint64_t tid,
                      std::atomic<uint32_t>* image_dispatch_flags,
                      DispatchResult* dispatch_result, Context** on_finish,
                      Context* on_dispatched);
  // 定时回调只补齐本桶负责的位，最后就绪者投递请求。
  void handle_throttle_ready(Tag&& tag, uint64_t flag);

};

} // namespace io
} // namespace librbd

extern template class librbd::io::QosImageDispatch<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_IO_QOS_IMAGE_DISPATCH_H
