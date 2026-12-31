// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IO_OBJECT_DISPATCH_SPEC_H
#define CEPH_LIBRBD_IO_OBJECT_DISPATCH_SPEC_H

#include "include/int_types.h"
#include "include/buffer.h"
#include "include/Context.h"
#include "include/rados/librados.hpp"
#include "common/zipkin_trace.h"
#include "librbd/Types.h"
#include "librbd/io/Types.h"
#include <variant>

namespace librbd {
namespace io {

struct ObjectDispatcherInterface;

// 一份分派描述贯穿各对象层，最终回调执行后自行释放。
struct ObjectDispatchSpec {
private:
  // helper to avoid extra heap allocation per object IO
  // 内嵌回调可跨多层反复续发，不能按独立堆对象删除。
  struct C_Dispatcher : public Context {
    // 回指所属描述，用于读取分派结果和释放整个请求。
    ObjectDispatchSpec* object_dispatch_spec;
    // 最终完成链的入口，日志等中间层可以替换并包裹它。
    Context* on_finish;

    // 绑定宿主与初始完成链，后续层复用同一上下文。
    C_Dispatcher(ObjectDispatchSpec* object_dispatch_spec, Context* on_finish)
      : object_dispatch_spec(object_dispatch_spec), on_finish(on_finish) {
    }

    // 每次被接管的层回调时决定继续还是结束。
    void complete(int r) override;
    // 只在终态通知完成链并删除宿主。
    void finish(int r) override;
  };

public:
  // 具有明确目标对象的操作共享编号，刷新不需要此基类。
  struct RequestBase {
    // 镜像布局映射出的对象序号，不是对象内字节位置。
    uint64_t object_no;

    // 保存分段阶段选定的目标。
    RequestBase(uint64_t object_no)
      : object_no(object_no) {
    }
  };

  // 读操作借用可写的区间表，数据和稀疏映射原地返回。
  struct ReadRequest : public RequestBase {
    // 由调用方维持到读完成，包含对象内范围及接收缓冲。
    ReadExtents* extents;
    // 控制父镜像回退等内部读行为。
    int read_flags;
    // 可选的对象版本输出，要求版本时对象缓存会放行。
    uint64_t* version;

    // 保存输出地址，不复制异步回填的容器。
    ReadRequest(uint64_t object_no, ReadExtents* extents, int read_flags,
                uint64_t* version)
      : RequestBase(object_no), extents(extents), read_flags(read_flags),
        version(version) {
    }
  };

  // 修改类操作共享对象内起点和可由中间层更新的日志编号。
  struct WriteRequestBase : public RequestBase {
    // 相对于目标对象开头的字节偏移。
    uint64_t object_off;
    // 零表示没有关联事件，多段写可共享同一镜像事件。
    uint64_t journal_tid;

    // 记录目标位置和事件，不假定各类写的长度来自同一字段。
    WriteRequestBase(uint64_t object_no, uint64_t object_off,
                     uint64_t journal_tid)
      : RequestBase(object_no), object_off(object_off),
        journal_tid(journal_tid) {
    }
  };

  // 丢弃只描述目标区间及策略，无需携带数据链。
  struct DiscardRequest : public WriteRequestBase {
    // 从对象内起点算起要丢弃的字节数。
    uint64_t object_len;
    // 控制克隆删除和对象映射更新等行为。
    int discard_flags;

    // 将丢弃策略与已选定的范围和事件绑定。
    DiscardRequest(uint64_t object_no, uint64_t object_off, uint64_t object_len,
                   int discard_flags, uint64_t journal_tid)
      : WriteRequestBase(object_no, object_off, journal_tid),
        object_len(object_len), discard_flags(discard_flags) {
    }
  };

  // 普通写用实际数据长度确定覆盖范围。
  struct WriteRequest : public WriteRequestBase {
    // 接管本对象需要写入的数据，直至某层消费。
    ceph::bufferlist data;
    // 对象专用写标志，可要求排他创建。
    int write_flags;
    // 有值时要求对象版本匹配，空值不附带版本断言。
    std::optional<uint64_t> assert_version;

    // 移入有效载荷，独立保存创建条件和版本条件。
    WriteRequest(uint64_t object_no, uint64_t object_off,
                 ceph::bufferlist&& data, int write_flags,
                 std::optional<uint64_t> assert_version, uint64_t journal_tid)
      : WriteRequestBase(object_no, object_off, journal_tid),
        data(std::move(data)), write_flags(write_flags),
        assert_version(assert_version) {
    }
  };

  // 重复写分别保存目标长度、缓冲映射和模式。
  struct WriteSameRequest : public WriteRequestBase {
    // 模式重复后覆盖的总字节数。
    uint64_t object_len;
    // 记录源缓冲各段的位置和长度，供需要展开模式的层使用。
    LightweightBufferExtents buffer_extents;
    // 用于重复填充的一份模式数据。
    ceph::bufferlist data;

    // 连同模式移入映射，使后续层可在镜像请求销毁后展开。
    WriteSameRequest(uint64_t object_no, uint64_t object_off,
                     uint64_t object_len,
                     LightweightBufferExtents&& buffer_extents,
                     ceph::bufferlist&& data, uint64_t journal_tid)
    : WriteRequestBase(object_no, object_off, journal_tid),
      object_len(object_len), buffer_extents(std::move(buffer_extents)),
      data(std::move(data)) {
    }
  };

  // 同一对象操作同时持有比较条件和替换内容。
  struct CompareAndWriteRequest : public WriteRequestBase {
    // 目标范围需要匹配的原始字节。
    ceph::bufferlist cmp_data;
    // 条件满足后写入的新字节。
    ceph::bufferlist data;
    // 借用可选的失配位置输出，分派描述不转换各层回填的字节偏移。
    uint64_t* mismatch_offset;

    // 移入两份数据，位置输出仍指向调用方存储。
    CompareAndWriteRequest(uint64_t object_no, uint64_t object_off,
                           ceph::bufferlist&& cmp_data, ceph::bufferlist&& data,
                           uint64_t* mismatch_offset,
                           uint64_t journal_tid)
      : WriteRequestBase(object_no, object_off, journal_tid),
        cmp_data(std::move(cmp_data)), data(std::move(data)),
        mismatch_offset(mismatch_offset) {
    }
  };

  // 刷新作用于分派链，无需对象编号或区间。
  struct FlushRequest {
    // 来源决定缓存和日志层采取的刷新策略。
    FlushSource flush_source;
    // 用户刷新可关联日志事件，无事件时为零。
    uint64_t journal_tid;

    // 保留刷新来源及编号直至各层处理结束。
    FlushRequest(FlushSource flush_source, uint64_t journal_tid)
      : flush_source(flush_source), journal_tid(journal_tid) {
    }
  };

  // 同一对象的多个区间共用一次快照差异查询。
  struct ListSnapsRequest : public RequestBase {
    // 待检查的对象内字节偏移和长度列表。
    Extents extents;
    // 当前对象独占的快照编号序列副本。
    SnapIds snap_ids;
    // 可控制是否查询父镜像、扩展至整对象或忽略清零区间。
    int list_snaps_flags;
    // 借用汇总回调为该对象预留的差异表。
    SnapshotDelta* snapshot_delta;

    // 接管查询输入，保留结果槽位地址供下层填充。
    ListSnapsRequest(uint64_t object_no, Extents&& extents,
                     SnapIds&& snap_ids, int list_snaps_flags,
                     SnapshotDelta* snapshot_delta)
      : RequestBase(object_no), extents(std::move(extents)),
        snap_ids(std::move(snap_ids)),list_snaps_flags(list_snaps_flags),
        snapshot_delta(snapshot_delta) {
    }
  };

  // 每份描述只承载一种操作，访问器按当前类型选择层接口。
  typedef std::variant<ReadRequest,
		       DiscardRequest,
		       WriteRequest,
		       WriteSameRequest,
		       CompareAndWriteRequest,
		       FlushRequest,
		       ListSnapsRequest> Request;

  // 作为层完成通知入口，生命周期与整份描述相同。
  C_Dispatcher dispatcher_ctx;

  // 借用所属镜像的对象分派器，续发时仍走同一注册表。
  ObjectDispatcherInterface* object_dispatcher;
  // 记录已到达的层，下次查找严格大于此值的已注册层。
  ObjectDispatchLayer dispatch_layer;
  // 缓存回写可要求刷新日志并声明失败会重试，日志层据此暂不提交失败区间。
  int object_dispatch_flags = 0;
  // 接管请求的层需在成功回调前给出继续或结束的决定。
  DispatchResult dispatch_result = DISPATCH_RESULT_INVALID;

  // 保存跨层传递的具体输入和输出地址。
  Request request;
  // 数据操作使用的快照视图，刷新和快照列举传空上下文。
  IOContext io_context;
  // 通用操作提示，与对象层专用标志分开传递。
  int op_flags;
  // 按值保存父跟踪，供各层关联同一操作。
  ZTracer::Trace parent_trace;

  // 构造尚未发送的读描述，起始层表示已经经过的位置。
  template <typename ImageCtxT>
  static ObjectDispatchSpec* create_read(
      ImageCtxT* image_ctx, ObjectDispatchLayer object_dispatch_layer,
      uint64_t object_no, ReadExtents* extents, IOContext io_context,
      int op_flags, int read_flags, const ZTracer::Trace &parent_trace,
      uint64_t* version, Context* on_finish) {
    // 绑定镜像分派器并借用读区间和版本输出。
    return new ObjectDispatchSpec(image_ctx->io_object_dispatcher,
                                  object_dispatch_layer,
                                  ReadRequest{object_no, extents,
                                              read_flags, version},
                                  io_context, op_flags, parent_trace,
                                  on_finish);
  }

  // 为已确定的对象区间构造丢弃描述。
  template <typename ImageCtxT>
  static ObjectDispatchSpec* create_discard(
      ImageCtxT* image_ctx, ObjectDispatchLayer object_dispatch_layer,
      uint64_t object_no, uint64_t object_off, uint64_t object_len,
      IOContext io_context, int discard_flags, uint64_t journal_tid,
      const ZTracer::Trace &parent_trace, Context *on_finish) {
    // 丢弃使用专有标志，通用操作标志置零。
    return new ObjectDispatchSpec(image_ctx->io_object_dispatcher,
                                  object_dispatch_layer,
                                  DiscardRequest{object_no, object_off,
                                                 object_len, discard_flags,
                                                 journal_tid},
                                  io_context, 0, parent_trace, on_finish);
  }

  // 构造普通写，允许调用方指定对象创建和版本条件。
  template <typename ImageCtxT>
  static ObjectDispatchSpec* create_write(
      ImageCtxT* image_ctx, ObjectDispatchLayer object_dispatch_layer,
      uint64_t object_no, uint64_t object_off, ceph::bufferlist&& data,
      IOContext io_context, int op_flags, int write_flags,
      std::optional<uint64_t> assert_version, uint64_t journal_tid,
      const ZTracer::Trace &parent_trace, Context *on_finish) {
    // 由描述接管数据，调用方随后可释放原缓冲容器。
    return new ObjectDispatchSpec(image_ctx->io_object_dispatcher,
                                  object_dispatch_layer,
                                  WriteRequest{object_no, object_off,
                                               std::move(data), write_flags,
                                               assert_version, journal_tid},
                                  io_context, op_flags, parent_trace,
                                  on_finish);
  }

  // 构造可由缓存展开或由核心直接执行的重复写。
  template <typename ImageCtxT>
  static ObjectDispatchSpec* create_write_same(
      ImageCtxT* image_ctx, ObjectDispatchLayer object_dispatch_layer,
      uint64_t object_no, uint64_t object_off, uint64_t object_len,
      LightweightBufferExtents&& buffer_extents, ceph::bufferlist&& data,
      IOContext io_context, int op_flags, uint64_t journal_tid,
      const ZTracer::Trace &parent_trace, Context *on_finish) {
    // 目标长度与模式、缓冲映射一起保留到接管层。
    return new ObjectDispatchSpec(image_ctx->io_object_dispatcher,
                                  object_dispatch_layer,
                                  WriteSameRequest{object_no, object_off,
                                                   object_len,
                                                   std::move(buffer_extents),
                                                   std::move(data),
                                                   journal_tid},
                                  io_context, op_flags, parent_trace,
                                  on_finish);
  }

  // 构造单个条件写请求，失配位置可由调用方选择是否接收。
  template <typename ImageCtxT>
  static ObjectDispatchSpec* create_compare_and_write(
      ImageCtxT* image_ctx, ObjectDispatchLayer object_dispatch_layer,
      uint64_t object_no, uint64_t object_off, ceph::bufferlist&& cmp_data,
      ceph::bufferlist&& write_data, IOContext io_context,
      uint64_t *mismatch_offset, int op_flags, uint64_t journal_tid,
      const ZTracer::Trace &parent_trace, Context *on_finish) {
    // 两条数据链一并移入描述，避免比较和写入分开调度。
    return new ObjectDispatchSpec(image_ctx->io_object_dispatcher,
                                  object_dispatch_layer,
                                  CompareAndWriteRequest{object_no,
                                                         object_off,
                                                         std::move(cmp_data),
                                                         std::move(write_data),
                                                         mismatch_offset,
                                                         journal_tid},
                                  io_context, op_flags, parent_trace,
                                  on_finish);
  }

  // 构造不绑定特定数据对象的刷新操作。
  template <typename ImageCtxT>
  static ObjectDispatchSpec* create_flush(
      ImageCtxT* image_ctx, ObjectDispatchLayer object_dispatch_layer,
      FlushSource flush_source, uint64_t journal_tid,
      const ZTracer::Trace &parent_trace, Context *on_finish) {
    // 只传递刷新来源和日志编号，数据上下文留空。
    return new ObjectDispatchSpec(image_ctx->io_object_dispatcher,
                                  object_dispatch_layer,
                                  FlushRequest{flush_source, journal_tid},
                                  {}, 0, parent_trace, on_finish);
  }

  // 为指定对象的全部查询范围构造一份快照请求。
  template <typename ImageCtxT>
  static ObjectDispatchSpec* create_list_snaps(
      ImageCtxT* image_ctx, ObjectDispatchLayer object_dispatch_layer,
      uint64_t object_no, Extents&& extents, SnapIds&& snap_ids,
      int list_snaps_flags, const ZTracer::Trace &parent_trace,
      SnapshotDelta* snapshot_delta, Context* on_finish) {
    // 快照序列直接指定版本，无需另传普通读写视图。
    return new ObjectDispatchSpec(image_ctx->io_object_dispatcher,
                                  object_dispatch_layer,
                                  ListSnapsRequest{object_no,
                                                   std::move(extents),
                                                   std::move(snap_ids),
                                                   list_snaps_flags,
                                                   snapshot_delta},
                                  {}, 0, parent_trace, on_finish);
  }

  // 从记录层之后开始或继续分派，调用后描述可能已经释放。
  void send();
  // 用负错误码提前终止，并沿原完成链通知。
  void fail(int r);

private:
  // 允许对象分派器访问内嵌上下文以传递两类回调。
  template <typename> friend class ObjectDispatcher;

  // 统一绑定回调、起始层和操作载荷，实际下发由调用方触发。
  ObjectDispatchSpec(ObjectDispatcherInterface* object_dispatcher,
                     ObjectDispatchLayer object_dispatch_layer,
                     Request&& request, IOContext io_context, int op_flags,
                     const ZTracer::Trace& parent_trace, Context* on_finish)
    : dispatcher_ctx(this, on_finish), object_dispatcher(object_dispatcher),
      dispatch_layer(object_dispatch_layer), request(std::move(request)),
      io_context(io_context), op_flags(op_flags), parent_trace(parent_trace) {
  }

};

} // namespace io
} // namespace librbd

#endif // CEPH_LIBRBD_IO_OBJECT_DISPATCH_SPEC_H
