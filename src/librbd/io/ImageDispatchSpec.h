// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IO_IMAGE_DISPATCH_SPEC_H
#define CEPH_LIBRBD_IO_IMAGE_DISPATCH_SPEC_H

#include "include/int_types.h"
#include "include/buffer.h"
#include "include/Context.h"
#include "common/zipkin_trace.h"
#include "librbd/io/AioCompletion.h"
#include "librbd/io/Types.h"
#include "librbd/io/ReadResult.h"
#include <atomic>
#include <variant>

namespace librbd {

class ImageCtx;

namespace io {

struct ImageDispatcherInterface;

// 一份规格从首次发送保留到镜像完成链末端，跨层共享游标和操作参数。
class ImageDispatchSpec {
private:
  // 恢复上下文直接嵌入规格，既能继续分派也能回收所属对象。
  // helper to avoid extra heap allocation per object IO
  struct C_Dispatcher : public Context {
    // 回指保存本轮调度结果的规格。
    ImageDispatchSpec* image_dispatch_spec;

    // 构造时与所属规格绑定，不能比规格存活更久。
    C_Dispatcher(ImageDispatchSpec* image_dispatch_spec)
      : image_dispatch_spec(image_dispatch_spec) {
    }

    // 按本层决定重试、继续或进入终态。
    void complete(int r) override;
    // 终态释放整份规格及其持有的完成引用。
    void finish(int r) override;
  };

public:
  // 读操作携带输出目标和独立于通用操作位的读策略。
  struct Read {
    // 保存读目标，核心层接手后交由分段汇总使用。
    ReadResult read_result;
    // 读专用位可要求跳过镜像范围裁剪。
    int read_flags;

    // 接管调用方提供的结果描述及读策略。
    Read(ReadResult &&read_result, int read_flags)
      : read_result(std::move(read_result)), read_flags(read_flags) {
    }
  };

  // 丢弃操作只需在公共范围之外记录粒度。
  struct Discard {
    // 对象范围修剪使用的字节粒度。
    uint32_t discard_granularity_bytes;

    // 原样保留粒度，留到映射出对象区间后使用。
    Discard(uint32_t discard_granularity_bytes)
      : discard_granularity_bytes(discard_granularity_bytes) {
    }
  };

  // 普通写按镜像区间顺序消费输入数据。
  struct Write {
    // 覆盖各段的写入字节链。
    bufferlist bl;

    // 移入缓冲链使其能跨异步调度存活。
    Write(bufferlist&& bl) : bl(std::move(bl)) {
    }
  };

  // 重复写保存一份可在目标范围重复的模式。
  struct WriteSame {
    // 模式长度可以小于目标总长度。
    bufferlist bl;

    // 移入模式，后续按对象布局决定是否展开。
    WriteSame(bufferlist&& bl) : bl(std::move(bl)) {
    }
  };

  // 比较写同时保留期望内容、替换内容和可选输出。
  struct CompareAndWrite {
    // 先与对象现有字节比较的期望值。
    bufferlist cmp_bl;
    // 比较通过后才写入的新值。
    bufferlist bl;
    // 可为空，非空时由下层回填不匹配的镜像字节偏移。
    uint64_t *mismatch_offset;

    // 接管两份输入链，偏移输出仍由调用方提供存储。
    CompareAndWrite(bufferlist&& cmp_bl, bufferlist&& bl,
                    uint64_t *mismatch_offset)
      : cmp_bl(std::move(cmp_bl)), bl(std::move(bl)),
        mismatch_offset(mismatch_offset) {
    }
  };

  // 刷新不依赖数据范围，以来源区分等待策略。
  struct Flush {
    // 回写来源可跳过镜像前序操作等待。
    FlushSource flush_source;

    // 跨层保留刷新来源直至对象刷新。
    Flush(FlushSource flush_source) : flush_source(flush_source) {
    }
  };

  // 快照查询为指定范围收集不同版本间的变化。
  struct ListSnaps {
    // 参与差异查询的快照编号集合。
    SnapIds snap_ids;
    // 控制快照差异查询的操作选项。
    int list_snaps_flags;
    // 借用调用方提供的差异输出，须覆盖异步汇总期。
    SnapshotDelta* snapshot_delta;

    // 转移编号集合并保留输出地址。
    ListSnaps(SnapIds&& snap_ids, int list_snaps_flags,
              SnapshotDelta* snapshot_delta)
      : snap_ids(std::move(snap_ids)), list_snaps_flags(list_snaps_flags),
        snapshot_delta(snapshot_delta) {
    }
  };

  // 每份规格只承载一种具体操作，预处理和发送据此分派。
  typedef std::variant<Read,
                       Discard,
                       Write,
                       WriteSame,
                       CompareAndWrite,
                       Flush,
                       ListSnaps> Request;

  // 供当前层恢复发送，也作为整笔完成链的最内层。
  C_Dispatcher dispatcher_ctx;

  // 首次发送和重入都回到创建时选定的镜像调度器。
  ImageDispatcherInterface* image_dispatcher;
  // 记录已访问的层，重启时可回退一个编号。
  ImageDispatchLayer dispatch_layer;
  // 共享标志记录区域及限流状态，未设置加密头位时使用数据区。
  std::atomic<uint32_t> image_dispatch_flags = 0;
  // 接手层必须在恢复前写明继续、重启或结束。
  DispatchResult dispatch_result = DISPATCH_RESULT_INVALID;

  // 规格持有一份引用，供各层挂接整笔完成回调。
  AioCompletion* aio_comp;
  // 区域内的字节偏移与长度对，预处理可就地缩短长度。
  Extents image_extents;
  // 当前操作特有的输入与输出描述。
  Request request;
  // 读路径保留读快照上下文，写路径稍后另取最新上下文。
  IOContext io_context;
  // 传给对象请求的通用操作位。
  int op_flags;
  // 保存上游跟踪信息供后续请求关联。
  ZTracer::Trace parent_trace;
  // 零表示尚未预处理，首次分派后跨层沿用同一编号。
  uint64_t tid = 0;

  // 建立读取规格，保留调用者指定的区域、读视图和输出目标。
  template <typename ImageCtxT = ImageCtx>
  static ImageDispatchSpec* create_read(
      ImageCtxT &image_ctx, ImageDispatchLayer image_dispatch_layer,
      AioCompletion *aio_comp, Extents &&image_extents, ImageArea area,
      ReadResult &&read_result, IOContext io_context, int op_flags,
      int read_flags, const ZTracer::Trace &parent_trace) {
    // 以指定层为已走过的位置，接管镜像区间和结果描述。
    return new ImageDispatchSpec(image_ctx.io_image_dispatcher,
                                 image_dispatch_layer, aio_comp,
                                 std::move(image_extents), area,
                                 Read{std::move(read_result), read_flags},
                                 io_context, op_flags, parent_trace);
  }

  // 建立丢弃规格，范围和粒度都按字节解释。
  template <typename ImageCtxT = ImageCtx>
  static ImageDispatchSpec* create_discard(
      ImageCtxT &image_ctx, ImageDispatchLayer image_dispatch_layer,
      AioCompletion *aio_comp, Extents &&image_extents, ImageArea area,
      uint32_t discard_granularity_bytes, const ZTracer::Trace &parent_trace) {
    // 丢弃无需在此固定写快照上下文。
    return new ImageDispatchSpec(image_ctx.io_image_dispatcher,
                                 image_dispatch_layer, aio_comp,
                                 std::move(image_extents), area,
                                 Discard{discard_granularity_bytes},
                                 {}, 0, parent_trace);
  }

  // 建立普通写规格，由核心写路径再取得写入上下文。
  template <typename ImageCtxT = ImageCtx>
  static ImageDispatchSpec* create_write(
      ImageCtxT &image_ctx, ImageDispatchLayer image_dispatch_layer,
      AioCompletion *aio_comp, Extents &&image_extents, ImageArea area,
      bufferlist &&bl, int op_flags, const ZTracer::Trace &parent_trace) {
    // 将输入链连同范围交给镜像调度器逐层传递。
    return new ImageDispatchSpec(image_ctx.io_image_dispatcher,
                                 image_dispatch_layer, aio_comp,
                                 std::move(image_extents), area,
                                 Write{std::move(bl)},
                                 {}, op_flags, parent_trace);
  }

  // 建立重复写规格，避免在调度前扩展整段模式。
  template <typename ImageCtxT = ImageCtx>
  static ImageDispatchSpec* create_write_same(
      ImageCtxT &image_ctx, ImageDispatchLayer image_dispatch_layer,
      AioCompletion *aio_comp, Extents &&image_extents, ImageArea area,
      bufferlist &&bl, int op_flags, const ZTracer::Trace &parent_trace) {
    // 用专用类型区分模式和普通写入的完整数据。
    return new ImageDispatchSpec(image_ctx.io_image_dispatcher,
                                 image_dispatch_layer, aio_comp,
                                 std::move(image_extents), area,
                                 WriteSame{std::move(bl)},
                                 {}, op_flags, parent_trace);
  }

  // 建立比较写规格，保留失败位置的可选输出地址。
  template <typename ImageCtxT = ImageCtx>
  static ImageDispatchSpec* create_compare_and_write(
      ImageCtxT &image_ctx, ImageDispatchLayer image_dispatch_layer,
      AioCompletion *aio_comp, Extents &&image_extents, ImageArea area,
      bufferlist &&cmp_bl, bufferlist &&bl, uint64_t *mismatch_offset,
      int op_flags, const ZTracer::Trace &parent_trace) {
    // 在同一请求中绑定比较内容和替换内容。
    return new ImageDispatchSpec(image_ctx.io_image_dispatcher,
                                 image_dispatch_layer, aio_comp,
                                 std::move(image_extents), area,
                                 CompareAndWrite{std::move(cmp_bl),
                                                 std::move(bl),
                                                 mismatch_offset},
                                 {}, op_flags, parent_trace);
  }

  // 建立不携带区间的刷新规格。
  template <typename ImageCtxT = ImageCtx>
  static ImageDispatchSpec* create_flush(
      ImageCtxT &image_ctx, ImageDispatchLayer image_dispatch_layer,
      AioCompletion *aio_comp, FlushSource flush_source,
      const ZTracer::Trace &parent_trace) {
    // 空区间无需映射，数据区只用作构造占位。
    return new ImageDispatchSpec(image_ctx.io_image_dispatcher,
                                 image_dispatch_layer, aio_comp, {},
                                 ImageArea::DATA /* dummy for {} */,
                                 Flush{flush_source}, {}, 0, parent_trace);
  }

  // 建立快照差异查询并关联调用方的汇总容器。
  template <typename ImageCtxT = ImageCtx>
  static ImageDispatchSpec* create_list_snaps(
      ImageCtxT &image_ctx, ImageDispatchLayer image_dispatch_layer,
      AioCompletion *aio_comp, Extents &&image_extents, ImageArea area,
      SnapIds&& snap_ids, int list_snaps_flags, SnapshotDelta* snapshot_delta,
      const ZTracer::Trace &parent_trace) {
    // 将范围和快照编号一并移交，输出容器不随规格移动。
    return new ImageDispatchSpec(image_ctx.io_image_dispatcher,
                                 image_dispatch_layer, aio_comp,
                                 std::move(image_extents), area,
                                 ListSnaps{std::move(snap_ids),
                                           list_snaps_flags, snapshot_delta},
                                 {}, 0, parent_trace);
  }

  // 完成链回收规格时归还构造期间取得的引用。
  ~ImageDispatchSpec() {
    aio_comp->put();
  }

  // 从保存的层游标恢复发送。
  void send();
  // 在尚未派发对象分段时终止并通知整笔失败。
  void fail(int r);

private:
  // 预留发送访问器声明，实际分派由镜像调度器实现。
  struct SendVisitor;
  // 写操作分类访问器在此仅有前置声明。
  struct IsWriteOpVisitor;
  // 令牌请求访问器在此未定义具体策略。
  struct TokenRequestedVisitor;

  // 建立完成链根节点并把区域编码到跨层标志中。
  ImageDispatchSpec(ImageDispatcherInterface* image_dispatcher,
                    ImageDispatchLayer image_dispatch_layer,
                    AioCompletion* aio_comp, Extents&& image_extents,
                    ImageArea area, Request&& request, IOContext io_context,
                    int op_flags, const ZTracer::Trace& parent_trace)
    : dispatcher_ctx(this), image_dispatcher(image_dispatcher),
      dispatch_layer(image_dispatch_layer), aio_comp(aio_comp),
      image_extents(std::move(image_extents)), request(std::move(request)),
      io_context(io_context), op_flags(op_flags), parent_trace(parent_trace) {
    // 一个完成对象不能同时绑定两份镜像规格。
    ceph_assert(aio_comp->image_dispatcher_ctx == nullptr);
    // 先接入内嵌回调，外层可以在其外包装自己的收尾动作。
    aio_comp->image_dispatcher_ctx = &dispatcher_ctx;
    // 调用方释放句柄后仍须保留完成对象直到规格销毁。
    aio_comp->get();

    // 区域决定裁剪与对象映射使用的坐标空间。
    switch (area) {
    // 默认零标志已表示数据区。
    case ImageArea::DATA:
      break;
    case ImageArea::CRYPTO_HEADER:
      // 仅置加密头位，后续层可在同一标志字上追加状态。
      image_dispatch_flags |= IMAGE_DISPATCH_FLAG_CRYPTO_HEADER;
      break;
    // 未知区域无法确定偏移解释方式，立即中止。
    default:
      ceph_abort();
    }
  }
};

} // namespace io
} // namespace librbd

#endif // CEPH_LIBRBD_IO_IMAGE_DISPATCH_SPEC_H
