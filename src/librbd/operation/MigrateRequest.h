// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_OPERATION_MIGRATE_REQUEST_H
#define CEPH_LIBRBD_OPERATION_MIGRATE_REQUEST_H

#include "librbd/operation/Request.h"
#include "librbd/Types.h"

namespace librbd {

class ImageCtx;
class ProgressContext;

namespace operation {

// 遍历迁移源的重叠范围，按当前边界选择对象复制路径。
template <typename ImageCtxT = ImageCtx>
class MigrateRequest : public Request<ImageCtxT>
{
public:
  // 借用进度接收器，异步结果经基类交回调用者。
  MigrateRequest(ImageCtxT &image_ctx, Context *on_finish,
                 ProgressContext &prog_ctx)
    : Request<ImageCtxT>(image_ctx, on_finish), m_prog_ctx(prog_ctx) {
  }

protected:
  // 从迁移信息确定本轮对象范围。
  void send_op() override;
  // 对象批次汇总即为该请求的终态。
  bool should_complete(int r) override;
  // 绕过基类在操作开始前自动追加日志事件的路径。
  bool can_affect_io() const override {
    return true;
  }
  // 迁移没有可构造的此类操作事件，误入会直接中止。
  journal::Event create_event(uint64_t op_tid) const override {
    ceph_abort();
    return journal::UnknownEvent();
  }

private:
  /**
   * Migrate goes through the following state machine to copy objects
   * from the parent (migrating source) image:
   *
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * MIGRATE_OBJECTS
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   *
   */

  // 调度器通过该引用汇报迁移进度。
  ProgressContext &m_prog_ctx;

  // 按管理操作并发上限发起对象迁移。
  void migrate_objects();
  // 将首个保留的错误或成功结果交给完成入口。
  void handle_migrate_objects(int r);

  // 按完整迁移重叠字节数计算对象数，不按当前镜像大小截断。
  uint64_t get_num_overlap_objects();
};

} // namespace operation
} // namespace librbd

extern template class librbd::operation::MigrateRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_OPERATION_MIGRATE_REQUEST_H
