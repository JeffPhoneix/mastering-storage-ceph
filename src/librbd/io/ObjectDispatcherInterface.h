// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IO_OBJECT_DISPATCHER_INTERFACE_H
#define CEPH_LIBRBD_IO_OBJECT_DISPATCHER_INTERFACE_H

#include "include/int_types.h"
#include "librbd/io/DispatcherInterface.h"
#include "librbd/io/ObjectDispatchInterface.h"

struct Context;

namespace librbd {
namespace io {

// 镜像持有整个对象分派链的接口，普通发送和层管理由基类提供。
struct ObjectDispatcherInterface
  : public DispatcherInterface<ObjectDispatchInterface> {
public:
  // 逐层请求缓存失效，遍历结束回报零，不汇总各层错误。
  virtual void invalidate_cache(Context* on_finish) = 0;
  // 父镜像关系变化后可单独重置缓存的对象存在性信息。
  virtual void reset_existence_cache(Context* on_finish) = 0;

  // 广播对象内被覆盖的字节范围，携带旧事件和可为零的新事件编号。
  virtual void extent_overwritten(
      uint64_t object_no, uint64_t object_off, uint64_t object_len,
      uint64_t journal_tid, uint64_t new_journal_tid) = 0;

  // 父数据读回后、写入子对象前逐层处理稀疏缓冲，首个负值终止准备。
  virtual int prepare_copyup(
      uint64_t object_no,
      SnapshotSparseBufferlist* snapshot_sparse_bufferlist) = 0;

};

} // namespace io
} // namespace librbd

#endif // CEPH_LIBRBD_IO_OBJECT_DISPATCHER_INTERFACE_H
