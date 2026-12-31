// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MIGRATION_FORMAT_INTERFACE_H
#define CEPH_LIBRBD_MIGRATION_FORMAT_INTERFACE_H

#include "include/buffer_fwd.h"
#include "include/int_types.h"
#include "common/zipkin_trace.h"
#include "librbd/Types.h"
#include "librbd/io/Types.h"
#include <map>

struct Context;

namespace librbd {

namespace io {
struct AioCompletion;
struct ReadResult;
} // namespace io

namespace migration {

// 外部格式把底层字节流解释为带大小和快照视图的只读镜像。
struct FormatInterface {
  // 以源快照编号排序，打开请求逆序遍历以建立镜像快照上下文。
  typedef std::map<uint64_t, SnapInfo> SnapInfos;

  // 虚析构允许请求或分派层通过基类指针释放具体格式对象。
  virtual ~FormatInterface() {
  }

  // 打开完成后才能查询镜像元数据。
  virtual void open(Context* on_finish) = 0;
  // 由具体格式收尾底层资源并回报关闭结果。
  virtual void close(Context* on_finish) = 0;

  // 将各快照的名称、大小及父镜像等信息写入调用方的映射。
  virtual void get_snapshots(SnapInfos* snap_infos, Context* on_finish) = 0;
  // 按视图返回逻辑字节数，CEPH_NOSNAP 指当前头部。
  virtual void get_image_size(uint64_t snap_id, uint64_t* size,
                              Context* on_finish) = 0;

  // 接管镜像区间和结果缓冲，按指定读快照完成传入的异步请求。
  virtual void read(io::AioCompletion* aio_comp, uint64_t snap_id,
                    io::Extents&& image_extents, io::ReadResult&& read_result,
                    int op_flags, int read_flags,
                    const ZTracer::Trace &parent_trace) = 0;

  // 依据快照集合和查询标志填充区间差异，完成后由分派层接回结果。
  virtual void list_snaps(io::Extents&& image_extents, io::SnapIds&& snap_ids,
                          int list_snaps_flags,
                          io::SnapshotDelta* snapshot_delta,
                          const ZTracer::Trace &parent_trace,
                          Context* on_finish) = 0;
};

} // namespace migration
} // namespace librbd

#endif // CEPH_LIBRBD_MIGRATION_FORMAT_INTERFACE_H
