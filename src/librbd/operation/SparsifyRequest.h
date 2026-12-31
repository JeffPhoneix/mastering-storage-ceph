// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_OPERATION_SPARSIFY_REQUEST_H
#define CEPH_LIBRBD_OPERATION_SPARSIFY_REQUEST_H

#include "librbd/operation/Request.h"
#include "common/snap_types.h"

namespace librbd {

class ImageCtx;
class ProgressContext;

namespace operation {

// // 遍历镜像当前版本的数据对象，回收零区间并按需校正对象映射。
template <typename ImageCtxT = ImageCtx>
class SparsifyRequest : public Request<ImageCtxT>
{
public:
  // // 保存调用方指定的稀疏粒度，进度上下文须存活到整批请求结束。
  SparsifyRequest(ImageCtxT &image_ctx, size_t sparse_size, Context *on_finish,
                  ProgressContext &prog_ctx)
    : Request<ImageCtxT>(image_ctx, on_finish), m_sparse_size(sparse_size),
      m_prog_ctx(prog_ctx) {
  }

protected:
  // // 在所有权锁保护下启动对象遍历。
  void send_op() override;
  // // 仅接收整批结果，单对象重试由下层自行完成。
  bool should_complete(int r) override;
  // // 数据可能被改写，基类发送时跳过自动追加操作日志事件的分支。
  bool can_affect_io() const override {
    return true;
  }
  // // 此请求没有对应的操作事件，误入事件构造路径会终止进程。
  journal::Event create_event(uint64_t op_tid) const override {
    ceph_abort();
    return journal::UnknownEvent();
  }

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * SPARSIFY OBJECTS
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // // 以字节计，公开入口要求为不小于 4096 且不超过对象大小的二次幂。
  size_t m_sparse_size;
  // // 借用调用方的进度接口，按调度到的对象编号报告进展。
  ProgressContext &m_prog_ctx;

  // // 根据当前版本的对象数创建限并发任务。
  void sparsify_objects();
  // // 将中断、错误或成功交给基类的统一完成入口。
  void handle_sparsify_objects(int r);
};

} // namespace operation
} // namespace librbd

extern template class librbd::operation::SparsifyRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_OPERATION_SPARSIFY_REQUEST_H
