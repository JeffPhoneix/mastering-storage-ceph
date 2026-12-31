// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IO_IMAGE_REQUEST_H
#define CEPH_LIBRBD_IO_IMAGE_REQUEST_H

#include "include/int_types.h"
#include "include/buffer_fwd.h"
#include "common/zipkin_trace.h"
#include "osd/osd_types.h"
#include "librbd/Utils.h"
#include "librbd/Types.h"
#include "librbd/io/Types.h"
#include <list>
#include <utility>
#include <vector>

namespace librbd {
class ImageCtx;

namespace io {

class AioCompletion;
class ObjectDispatchSpec;
class ReadResult;

// 镜像核心层用短生命周期请求组织分段，异步结果交由完成对象持有。
template <typename ImageCtxT = ImageCtx>
class ImageRequest {
public:
  // 析构标记本次请求对象的跟踪结束，子请求此时可能仍在执行。
  virtual ~ImageRequest() {
    m_trace.event("finish");
  }

  // 接管镜像范围和读目标，在指定快照视图中读取。
  static void aio_read(ImageCtxT *ictx, AioCompletion *c,
                       Extents &&image_extents, ImageArea area,
                       ReadResult &&read_result, IOContext io_context,
                       int op_flags, int read_flags,
                       const ZTracer::Trace &parent_trace);
  // 传入按镜像区间顺序排列的连续写缓冲。
  static void aio_write(ImageCtxT *ictx, AioCompletion *c,
                        Extents &&image_extents, ImageArea area,
                        bufferlist &&bl, int op_flags,
			const ZTracer::Trace &parent_trace);
  // 指定对象内丢弃粒度，零表示保留原始范围。
  static void aio_discard(ImageCtxT *ictx, AioCompletion *c,
                          Extents &&image_extents, ImageArea area,
                          uint32_t discard_granularity_bytes,
                          const ZTracer::Trace &parent_trace);
  // 按刷新来源决定日志和等待条件，无需提供字节范围。
  static void aio_flush(ImageCtxT *ictx, AioCompletion *c,
                        FlushSource flush_source,
                        const ZTracer::Trace &parent_trace);
  // 用一份模式填充各目标区间，允许按对象展开。
  static void aio_writesame(ImageCtxT *ictx, AioCompletion *c,
                            Extents &&image_extents, ImageArea area,
                            bufferlist &&bl, int op_flags,
                            const ZTracer::Trace &parent_trace);
  // 传入预期值和新值，非空的不匹配位置指针需保持到回调结束。
  static void aio_compare_and_write(ImageCtxT *ictx, AioCompletion *c,
                                    Extents &&image_extents, ImageArea area,
                                    bufferlist &&cmp_bl, bufferlist &&bl,
                                    uint64_t *mismatch_offset, int op_flags,
                                    const ZTracer::Trace &parent_trace);

  // 要求完成对象已按对应类型启动，返回时可能仍有对象操作在途。
  void send();

  // 返回当前请求持有的跟踪引用，生命周期随请求结束。
  inline const ZTracer::Trace &get_trace() const {
    return m_trace;
  }

protected:
  // 表示一组对象分派指针，实际发送可逐个完成构造。
  typedef std::list<ObjectDispatchSpec*> ObjectRequests;

  // 借用镜像布局、日志及对象分派器。
  ImageCtxT &m_image_ctx;
  // 共享所有片段的完成状态，异步回调各自持有引用。
  AioCompletion *m_aio_comp;
  // 按输入顺序保存区域内的字节偏移和长度，丢弃可重建此表。
  Extents m_image_extents;
  // 决定区间按数据区还是加密头坐标解释。
  ImageArea m_image_area;
  // 对象分派沿用此跟踪上下文关联镜像操作。
  ZTracer::Trace m_trace;

  // 接管区间并从父跟踪创建本次镜像操作的记录。
  ImageRequest(ImageCtxT &image_ctx, AioCompletion *aio_comp,
               Extents &&image_extents, ImageArea area, const char *trace_name,
               const ZTracer::Trace &parent_trace)
    : m_image_ctx(image_ctx), m_aio_comp(aio_comp),
      m_image_extents(std::move(image_extents)), m_image_area(area),
      m_trace(librbd::util::create_trace(image_ctx, trace_name, parent_trace)) {
    m_trace.event("start");
  }

  // 默认按读写类型限频更新时间，非数据操作可以覆盖为空实现。
  virtual void update_timestamp();
  // 派生类负责登记待完成数量并发出具体请求。
  virtual void send_request() = 0;

  // 为启动校验和时间戳选择提供操作类型。
  virtual aio_type_t get_aio_type() const = 0;
  // 提供跟踪镜像请求时使用的操作名称。
  virtual const char *get_request_type() const = 0;
};

// 前台读将对象片段按缓冲映射还原到同一读目标。
template <typename ImageCtxT = ImageCtx>
class ImageReadRequest : public ImageRequest<ImageCtxT> {
public:
  // 接收读视图和两组标志，结果容器转存到完成对象。
  ImageReadRequest(ImageCtxT &image_ctx, AioCompletion *aio_comp,
                   Extents &&image_extents, ImageArea area,
                   ReadResult &&read_result, IOContext io_context, int op_flags,
                   int read_flags, const ZTracer::Trace &parent_trace);

protected:
  // 先判断是否预读，再按前台映射数量登记完成计数。
  void send_request() override;

  // 读类型使成功的最终回调执行结果组装。
  aio_type_t get_aio_type() const override {
    return AIO_TYPE_READ;
  }
  // 标识异步镜像读入口。
  const char *get_request_type() const override {
    return "aio_read";
  }

private:
  // 固定各对象读及预读共用的快照视图。
  IOContext m_io_context;
  // 通用操作提示，其中随机访问会抑制预读。
  int m_op_flags;
  // 仅用于前台对象读取的内部标志。
  int m_read_flags;
};

// 普通写、丢弃、重复写和比较写共享分段及日志顺序。
template <typename ImageCtxT = ImageCtx>
class AbstractImageWriteRequest : public ImageRequest<ImageCtxT> {
protected:
  using typename ImageRequest<ImageCtxT>::ObjectRequests;

  // 保存目标区域和镜像区间，数据载荷由具体写类型管理。
  AbstractImageWriteRequest(ImageCtxT &image_ctx, AioCompletion *aio_comp,
                            Extents &&image_extents, ImageArea area,
                            const char *trace_name,
			    const ZTracer::Trace &parent_trace)
    : ImageRequest<ImageCtxT>(image_ctx, aio_comp, std::move(image_extents),
                              area, trace_name, parent_trace) {
  }

  // 完成范围筛选后才登记计数和追加事件。
  void send_request() override;

  // 默认零表示保留原范围，一要求反向重建，负值拒绝整笔写。
  virtual int prune_object_extents(
      LightweightObjectExtents* object_extents) const {
    return 0;
  }

  // 同一批对象共享下发时取得的写视图及日志事件编号。
  void send_object_requests(const LightweightObjectExtents &object_extents,
                            IOContext io_context, uint64_t journal_tid);
  // 按片段构造待发操作，单段标记决定能否转移整份输入。
  virtual ObjectDispatchSpec *create_object_request(
      const LightweightObjectExtent &object_extent, IOContext io_context,
      uint64_t journal_tid, bool single_extent, Context *on_finish) = 0;

  // 在拆走输入前记录镜像事件，返回下层使用的编号。
  virtual uint64_t append_journal_event() = 0;
  // 统计长度以筛选对象片段前累计的逻辑字节数为准。
  virtual void update_stats(size_t length) = 0;
};

// 普通写按缓冲映射拆出每个对象所需的数据。
template <typename ImageCtxT = ImageCtx>
class ImageWriteRequest : public AbstractImageWriteRequest<ImageCtxT> {
public:
  // 接管整笔输入以便先记录日志再分段取数。
  ImageWriteRequest(ImageCtxT &image_ctx, AioCompletion *aio_comp,
                    Extents &&image_extents, ImageArea area, bufferlist &&bl,
                    int op_flags, const ZTracer::Trace &parent_trace)
    : AbstractImageWriteRequest<ImageCtxT>(
        image_ctx, aio_comp, std::move(image_extents), area,
        "write", parent_trace),
      m_bl(std::move(bl)), m_op_flags(op_flags) {
  }

protected:
  using typename ImageRequest<ImageCtxT>::ObjectRequests;

  // 校验调用方按普通写初始化完成对象。
  aio_type_t get_aio_type() const override {
    return AIO_TYPE_WRITE;
  }
  // 标识普通写的异步入口。
  const char *get_request_type() const override {
    return "aio_write";
  }

  // 将分散的源缓冲片段按对象顺序接入输出链。
  void assemble_extent(const LightweightObjectExtent &object_extent,
                       bufferlist *bl);

  // 条件允许时直接移交整条缓冲，否则只取当前段。
  ObjectDispatchSpec *create_object_request(
      const LightweightObjectExtent &object_extent, IOContext io_context,
      uint64_t journal_tid, bool single_extent, Context *on_finish) override;

  // 保存镜像范围和对应写入内容。
  uint64_t append_journal_event() override;
  // 每笔镜像写只计一次请求及其逻辑长度。
  void update_stats(size_t length) override;

private:
  // 按镜像区间拼接的源数据，供所有目标对象取用。
  bufferlist m_bl;
  // 传给每个普通对象写的通用操作提示。
  int m_op_flags;
};

// 丢弃在对象坐标内筛选可释放区间，必要时保留尾部截断。
template <typename ImageCtxT = ImageCtx>
class ImageDiscardRequest : public AbstractImageWriteRequest<ImageCtxT> {
public:
  // 保存字节粒度，映射后再按对象大小限制有效值。
  ImageDiscardRequest(ImageCtxT &image_ctx, AioCompletion *aio_comp,
                      Extents&& image_extents, ImageArea area,
                      uint32_t discard_granularity_bytes,
                      const ZTracer::Trace &parent_trace)
    : AbstractImageWriteRequest<ImageCtxT>(
        image_ctx, aio_comp, std::move(image_extents), area,
        "discard", parent_trace),
      m_discard_granularity_bytes(discard_granularity_bytes) {
  }

protected:
  using typename ImageRequest<ImageCtxT>::ObjectRequests;

  // 丢弃有独立的完成类型，沿用写类的修改时间逻辑。
  aio_type_t get_aio_type() const override {
    return AIO_TYPE_DISCARD;
  }
  // 标识异步丢弃入口。
  const char *get_request_type() const override {
    return "aio_discard";
  }

  // 生成禁止直接移除有父数据的克隆对象的丢弃操作。
  ObjectDispatchSpec *create_object_request(
      const LightweightObjectExtent &object_extent, IOContext io_context,
      uint64_t journal_tid, bool single_extent, Context *on_finish) override;

  // 以调整后的镜像区间记录丢弃。
  uint64_t append_journal_event() override;
  // 统计传入的逻辑长度，可能包含被跳过的部分。
  void update_stats(size_t length) override;

  // 对齐、缩短或删除对象区间，并报告是否需要重建镜像范围。
  int prune_object_extents(
      LightweightObjectExtents* object_extents) const override;

private:
  // 零关闭粒度筛选，非零值按字节指定对齐边界。
  uint32_t m_discard_granularity_bytes;
};

// 刷新通过对象分派链通知各层，外层只等待一次完成。
template <typename ImageCtxT = ImageCtx>
class ImageFlushRequest : public ImageRequest<ImageCtxT> {
public:
  // 使用空范围，数据区标记在此仅作占位。
  ImageFlushRequest(ImageCtxT &image_ctx, AioCompletion *aio_comp,
                    FlushSource flush_source,
                    const ZTracer::Trace &parent_trace)
    : ImageRequest<ImageCtxT>(image_ctx, aio_comp, {},
                              ImageArea::DATA /* dummy for {} */,
                              "flush", parent_trace),
      m_flush_source(flush_source) {
  }

protected:
  using typename ImageRequest<ImageCtxT>::ObjectRequests;

  // 刷新本身不更新镜像访问或修改时间。
  void update_timestamp() override {
  }
  // 按来源安排等待并向对象层发送刷新。
  void send_request() override;

  // 要求上层使用刷新类型初始化完成对象。
  aio_type_t get_aio_type() const override {
    return AIO_TYPE_FLUSH;
  }
  // 标识异步刷新入口。
  const char *get_request_type() const override {
    return "aio_flush";
  }

private:
  // 区分用户、回写和其他内部刷新路径。
  FlushSource m_flush_source;

};

// 重复写将目标长度与模式长度分开保存。
template <typename ImageCtxT = ImageCtx>
class ImageWriteSameRequest : public AbstractImageWriteRequest<ImageCtxT> {
public:
  // 接管重复模式，实际写入长度由镜像范围决定。
  ImageWriteSameRequest(ImageCtxT &image_ctx, AioCompletion *aio_comp,
                        Extents&& image_extents, ImageArea area,
                        bufferlist &&bl, int op_flags,
                        const ZTracer::Trace &parent_trace)
    : AbstractImageWriteRequest<ImageCtxT>(
        image_ctx, aio_comp, std::move(image_extents), area,
        "writesame", parent_trace),
      m_data_bl(std::move(bl)), m_op_flags(op_flags) {
  }

protected:
  using typename ImageRequest<ImageCtxT>::ObjectRequests;

  // 即使某段展开成普通写，镜像完成类型仍为重复写。
  aio_type_t get_aio_type() const override {
    return AIO_TYPE_WRITESAME;
  }
  // 标识异步重复写入口。
  const char *get_request_type() const override {
    return "aio_writesame";
  }

  // 逐对象判断模式边界是否允许直接重复。
  ObjectDispatchSpec *create_object_request(
      const LightweightObjectExtent &object_extent, IOContext io_context,
      uint64_t journal_tid, bool single_extent, Context *on_finish) override;

  // 记录原始模式和目标范围，避免按展开长度保存数据。
  uint64_t append_journal_event() override;
  // 按填充后的目标长度计量。
  void update_stats(size_t length) override;
private:
  // 所有片段共用的模式字节链。
  bufferlist m_data_bl;
  // 两种对象写形式均继承这些操作提示。
  int m_op_flags;
};

// 比较写要求单个对象片段且不能跨越条带单元。
template <typename ImageCtxT = ImageCtx>
class ImageCompareAndWriteRequest : public AbstractImageWriteRequest<ImageCtxT> {
public:
  using typename ImageRequest<ImageCtxT>::ObjectRequests;

  // 接管两份输入，保留调用方提供的可选位置输出。
  ImageCompareAndWriteRequest(ImageCtxT &image_ctx, AioCompletion *aio_comp,
                              Extents &&image_extents, ImageArea area,
                              bufferlist &&cmp_bl, bufferlist &&bl,
                              uint64_t *mismatch_offset, int op_flags,
                              const ZTracer::Trace &parent_trace)
      : AbstractImageWriteRequest<ImageCtxT>(
          image_ctx, aio_comp, std::move(image_extents), area,
          "compare_and_write", parent_trace),
        m_cmp_bl(std::move(cmp_bl)), m_bl(std::move(bl)),
        m_mismatch_offset(mismatch_offset), m_op_flags(op_flags) {
  }

protected:
  // 按相同映射分别提取新值和比较值。
  void assemble_extent(const LightweightObjectExtent &object_extent,
                       bufferlist *bl, bufferlist *cmp_bl);

  // 将两个缓冲交给同一对象请求执行条件写。
  ObjectDispatchSpec *create_object_request(
      const LightweightObjectExtent &object_extent, IOContext io_context,
      uint64_t journal_tid, bool single_extent, Context *on_finish) override;

  // 为单个镜像区间同时记录比较内容和替换内容。
  uint64_t append_journal_event() override;
  // 只按目标长度计量一次。
  void update_stats(size_t length) override;

  // 区分条件写和无条件写的完成类型。
  aio_type_t get_aio_type() const override {
    return AIO_TYPE_COMPARE_AND_WRITE;
  }
  // 标识异步比较写入口。
  const char *get_request_type() const override {
    return "aio_compare_and_write";
  }

  // 越过条带边界或映射成多段时返回参数错误。
  int prune_object_extents(
      LightweightObjectExtents* object_extents) const override;

private:
  // 期望目标当前位置已有的字节。
  bufferlist m_cmp_bl;
  // 比较成功后写入的替换字节。
  bufferlist m_bl;
  // 可为空，核心层反向映射到镜像区域，加密层直接返回比较缓冲内的字节下标。
  uint64_t *m_mismatch_offset;
  // 传给对象比较写的通用操作标志。
  int m_op_flags;
};

// 快照查询按对象聚合范围，再将稀疏差异转回镜像坐标。
template <typename ImageCtxT = ImageCtx>
class ImageListSnapsRequest : public ImageRequest<ImageCtxT> {
public:
  // 接管快照序列，输出表由调用方维持到查询结束。
  ImageListSnapsRequest(
      ImageCtxT& image_ctx, AioCompletion* aio_comp,
      Extents&& image_extents, ImageArea area, SnapIds&& snap_ids,
      int list_snaps_flags, SnapshotDelta* snapshot_delta,
      const ZTracer::Trace& parent_trace);

protected:
  // 列举差异不更新访问时间或修改时间。
  void update_timestamp() override {}
  // 内层等待所有对象查询，外层等待差异组装。
  void send_request() override;

  // 使用通用完成类型，避免触发普通读的数据组装。
  aio_type_t get_aio_type() const override {
    return AIO_TYPE_GENERIC;
  }
  // 标识镜像快照差异查询。
  const char *get_request_type() const override {
    return "list-snaps";
  }

private:
  // 每个对象查询都取得这份快照编号序列的副本。
  SnapIds m_snap_ids;
  // 控制各对象生成差异的方式。
  int m_list_snaps_flags;
  // 外部结果表按写入和读取快照对组织区域内稀疏区间。
  SnapshotDelta* m_snapshot_delta;
};

} // namespace io
} // namespace librbd

extern template class librbd::io::ImageRequest<librbd::ImageCtx>;
extern template class librbd::io::ImageReadRequest<librbd::ImageCtx>;
extern template class librbd::io::AbstractImageWriteRequest<librbd::ImageCtx>;
extern template class librbd::io::ImageWriteRequest<librbd::ImageCtx>;
extern template class librbd::io::ImageDiscardRequest<librbd::ImageCtx>;
extern template class librbd::io::ImageFlushRequest<librbd::ImageCtx>;
extern template class librbd::io::ImageWriteSameRequest<librbd::ImageCtx>;
extern template class librbd::io::ImageCompareAndWriteRequest<librbd::ImageCtx>;
extern template class librbd::io::ImageListSnapsRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_IO_IMAGE_REQUEST_H
