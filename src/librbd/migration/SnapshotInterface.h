// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MIGRATION_SNAPSHOT_INTERFACE_H
#define CEPH_LIBRBD_MIGRATION_SNAPSHOT_INTERFACE_H

#include "include/buffer_fwd.h"
#include "include/int_types.h"
#include "common/zipkin_trace.h"
#include "librbd/Types.h"
#include "librbd/io/Types.h"
#include <string>

struct Context;

namespace librbd {

namespace io {
struct AioCompletion;
struct ReadResult;
} // namespace io

namespace migration {

// 将一个源版本封装成可独立打开、读取和枚举区间的视图。
struct SnapshotInterface {
  // 支持通过版本表中的接口指针销毁具体快照。
  virtual ~SnapshotInterface() {
  }

  // 首个版本的前驱为空，后续传入前驱指针时其打开回调可能尚未到达。
  virtual void open(SnapshotInterface* previous_snapshot,
                    Context* on_finish) = 0;
  // 允许格式层为每个版本分别登记关闭完成通知。
  virtual void close(Context* on_finish) = 0;

  // 打开成功后返回版本自身持有的元数据，跨版本生命周期使用时需复制。
  virtual const SnapInfo& get_snap_info() const = 0;

  // 接管逻辑区间和结果对象，读完成或失败由传入的异步完成对象汇总。
  virtual void read(io::AioCompletion* aio_comp, io::Extents&& image_extents,
                    io::ReadResult&& read_result, int op_flags, int read_flags,
                    const ZTracer::Trace &parent_trace) = 0;

  // 只填本版本的稀疏区间，跨快照的覆盖关系由格式层合并。
  virtual void list_snap(io::Extents&& image_extents, int list_snaps_flags,
                         io::SparseExtents* sparse_extents,
                         const ZTracer::Trace &parent_trace,
                         Context* on_finish) = 0;
};

} // namespace migration
} // namespace librbd

#endif // CEPH_LIBRBD_MIGRATION_SNAPSHOT_INTERFACE_H
