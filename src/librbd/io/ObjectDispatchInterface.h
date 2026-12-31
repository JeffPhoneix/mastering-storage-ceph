// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IO_OBJECT_DISPATCH_INTERFACE_H
#define CEPH_LIBRBD_IO_OBJECT_DISPATCH_INTERFACE_H

#include "include/int_types.h"
#include "include/buffer.h"
#include "include/rados/librados.hpp"
#include "common/zipkin_trace.h"
#include "librbd/Types.h"
#include "librbd/io/Types.h"

struct Context;
struct RWLock;

namespace librbd {
namespace io {

struct AioCompletion;
struct ObjectDispatchInterface;
struct ObjectDispatchSpec;

// 每个对象层实现此契约，返回真表示接管本轮，返回假则分派器继续向下查找。
struct ObjectDispatchInterface {
  // 通用分派器通过此类型调用单层接口。
  typedef ObjectDispatchInterface Dispatch;
  // 层编号决定遍历顺序，续发从编号更大的已注册层开始。
  typedef ObjectDispatchLayer DispatchLayer;
  // 请求描述跨层保存载荷和回调链。
  typedef ObjectDispatchSpec DispatchSpec;

  // 允许分派器按接口指针销毁已关闭的具体层。
  virtual ~ObjectDispatchInterface() {
  }

  // 返回在同一个对象分派器内唯一的层编号。
  virtual ObjectDispatchLayer get_dispatch_layer() const = 0;

  // 层停止服务后通过回调交还关闭流程。
  virtual void shut_down(Context* on_finish) = 0;

  // 接管层用分派结果决定续发或结束，通过层回调通知，最终回调可由中间层包装。
  // 读区间原地接收数据，版本输出可为空，要求版本时对象缓存放行。
  virtual bool read(
      uint64_t object_no, ReadExtents* extents, IOContext io_context,
      int op_flags, int read_flags, const ZTracer::Trace &parent_trace,
      uint64_t* version, int* object_dispatch_flags,
      DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) = 0;

  // 按对象内字节范围丢弃，沿链传递克隆策略和日志事件号。
  virtual bool discard(
      uint64_t object_no, uint64_t object_off, uint64_t object_len,
      IOContext io_context, int discard_flags,
      const ZTracer::Trace &parent_trace, int* object_dispatch_flags,
      uint64_t* journal_tid, DispatchResult* dispatch_result,
      Context**on_finish, Context* on_dispatched) = 0;

  // 带版本断言或排他创建标志时，ObjectCacher 保留写数据，等重叠的在途回写结束后续发。
  virtual bool write(
      uint64_t object_no, uint64_t object_off, ceph::bufferlist&& data,
      IOContext io_context, int op_flags, int write_flags,
      std::optional<uint64_t> assert_version,
      const ZTracer::Trace &parent_trace, int* object_dispatch_flags,
      uint64_t* journal_tid, DispatchResult* dispatch_result,
      Context**on_finish, Context* on_dispatched) = 0;

  // 重复写分别传目标总长度、源缓冲映射和模式字节。
  virtual bool write_same(
      uint64_t object_no, uint64_t object_off, uint64_t object_len,
      LightweightBufferExtents&& buffer_extents, ceph::bufferlist&& data,
      IOContext io_context, int op_flags, const ZTracer::Trace &parent_trace,
      int* object_dispatch_flags, uint64_t* journal_tid,
      DispatchResult* dispatch_result, Context**on_finish,
      Context* on_dispatched) = 0;

  // 条件写同时传入预期值和替换值，允许调用方省略失配位置。
  virtual bool compare_and_write(
      uint64_t object_no, uint64_t object_off, ceph::bufferlist&& cmp_data,
      ceph::bufferlist&& write_data, IOContext io_context, int op_flags,
      const ZTracer::Trace &parent_trace, uint64_t* mismatch_offset,
      int* object_dispatch_flags, uint64_t* journal_tid,
      DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) = 0;

  // 刷新按来源和日志编号协调各层，可包装最终回调并在本层结束后续发。
  virtual bool flush(
      FlushSource flush_source, const ZTracer::Trace &parent_trace,
      uint64_t* journal_tid, DispatchResult* dispatch_result,
      Context** on_finish, Context* on_dispatched) = 0;

  // 一次查询同一对象的多个区间，差异写入调用方指定的表。
  virtual bool list_snaps(
      uint64_t object_no, Extents&& extents, SnapIds&& snap_ids,
      int list_snap_flags, const ZTracer::Trace &parent_trace,
      SnapshotDelta* snapshot_delta, int* object_dispatch_flags,
      DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) = 0;

  // 接管缓存失效时负责回调迭代器，否则直接返回假。
  virtual bool invalidate_cache(Context* on_finish) = 0;
  // 允许只清除对象存在性判断，供父镜像关系变化后重新查询。
  virtual bool reset_existence_cache(Context* on_finish) = 0;

  // 同步接收被覆盖的对象范围和新旧事件编号，供日志层安排提交。
  virtual void extent_overwritten(
      uint64_t object_no, uint64_t object_off, uint64_t object_len,
      uint64_t journal_tid, uint64_t new_journal_tid) = 0;

  // 允许原地变换各快照的稀疏数据，负值会终止后续准备。
  virtual int prepare_copyup(
      uint64_t object_no,
      SnapshotSparseBufferlist* snapshot_sparse_bufferlist) = 0;

};

} // namespace io
} // namespace librbd

#endif // CEPH_LIBRBD_IO_OBJECT_DISPATCH_INTERFACE_H
