// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IO_OBJECT_DISPATCHER_H
#define CEPH_LIBRBD_IO_OBJECT_DISPATCHER_H

#include "include/int_types.h"
#include "common/ceph_mutex.h"
#include "librbd/io/Dispatcher.h"
#include "librbd/io/ObjectDispatchInterface.h"
#include "librbd/io/ObjectDispatchSpec.h"
#include "librbd/io/ObjectDispatcherInterface.h"
#include "librbd/io/Types.h"
#include <map>

struct Context;

namespace librbd {

struct ImageCtx;

namespace io {

// 复用通用层注册表和发送循环，将对象请求分派到对应操作接口。
template <typename ImageCtxT = ImageCtx>
class ObjectDispatcher
  : public Dispatcher<ImageCtxT, ObjectDispatcherInterface> {
public:
  // 创建时安装核心层，其他层可按编号插入其前。
  ObjectDispatcher(ImageCtxT* image_ctx);

  // 从对象链起点遍历各层，使缓存内容失效。
  void invalidate_cache(Context* on_finish) override;
  // 只请求各层重置对象存在性缓存。
  void reset_existence_cache(Context* on_finish) override;

  // 在注册表共享锁下同步广播覆盖范围和事件编号。
  void extent_overwritten(
      uint64_t object_no, uint64_t object_off, uint64_t object_len,
      uint64_t journal_tid, uint64_t new_journal_tid) override;

  // 按层顺序原地准备各快照数据，失败时向复制方传错。
  int prepare_copyup(
      uint64_t object_no,
      SnapshotSparseBufferlist* snapshot_sparse_bufferlist) override;

  // 复用可在异步层回调后继续前进的迭代器。
  using typename Dispatcher<ImageCtxT, ObjectDispatcherInterface>::C_LayerIterator;

  // 数据缓存失效直接使用通用迭代实现。
  using typename Dispatcher<ImageCtxT, ObjectDispatcherInterface>::C_InvalidateCache;

protected:
  // 返回当前层是否接管，供基类决定是否立即访问下一层。
  bool send_dispatch(ObjectDispatchInterface* object_dispatch,
                     ObjectDispatchSpec* object_dispatch_spec) override;

private:
  // 将通用遍历动作绑定到存在性缓存重置。
  struct C_ResetExistenceCache;
  // 从请求变体中选择与当前层匹配的操作重载。
  struct SendVisitor;

};

} // namespace io
} // namespace librbd

extern template class librbd::io::ObjectDispatcher<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_IO_OBJECT_DISPATCHER_H
