// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MIGRATION_STREAM_INTERFACE_H
#define CEPH_LIBRBD_MIGRATION_STREAM_INTERFACE_H

#include "include/buffer_fwd.h"
#include "include/int_types.h"
#include "librbd/io/Types.h"

struct Context;

namespace librbd {
namespace migration {

// 格式层通过这组接口读取源的物理字节，快照选择和逻辑地址转换由上层完成。
struct StreamInterface {
  // 允许持有接口指针的格式对象销毁具体后端。
  virtual ~StreamInterface() {
  }

  // 后端通过回调报告能否开始查询大小和读取。
  virtual void open(Context* on_finish) = 0;
  // 关闭结果交给调用方，流对象的持有期由外层另行管理。
  virtual void close(Context* on_finish) = 0;

  // 成功时写回源流字节数，带格式头的文件长度可以不同于虚拟容量。
  virtual void get_size(uint64_t* size, Context* on_finish) = 0;

  // 按区间顺序将字节交给输出缓冲，调用方须保留缓冲直到回调。
  virtual void read(io::Extents&& byte_extents, bufferlist* data,
                    Context* on_finish) = 0;

  // 向结果追加指定字节范围的分配状态，无法识别空洞的后端可全部报告为数据。
  virtual void list_sparse_extents(io::Extents&& byte_extents,
                                   io::SparseExtents* sparse_extents,
                                   Context* on_finish) = 0;
};

} // namespace migration
} // namespace librbd

#endif // CEPH_LIBRBD_MIGRATION_STREAM_INTERFACE_H
