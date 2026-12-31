// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_OPERATION_FLATTEN_REQUEST_H
#define CEPH_LIBRBD_OPERATION_FLATTEN_REQUEST_H

#include "librbd/operation/Request.h"

namespace librbd {

class ImageCtx;
class ProgressContext;

namespace operation {

// 先把依赖父镜像的数据复制到本地，再分别解除两端关系。
template <typename ImageCtxT = ImageCtx>
class FlattenRequest : public Request<ImageCtxT>
{
public:
  // 调用者已按布局拆分加密头和数据区，传入对象号及对象数。
  FlattenRequest(ImageCtxT &image_ctx, Context *on_finish,
                 uint64_t start_object_no, uint64_t overlap_objects,
                 ProgressContext& prog_ctx)
      : Request<ImageCtxT>(image_ctx, on_finish),
        m_start_object_no(start_object_no),
        m_overlap_objects(overlap_objects),
        m_prog_ctx(prog_ctx) {}

protected:
  // 从数据区重叠范围开始扁平化。
  void send_op() override;
  // 由各阶段决定是否结束，此处接受最终结果。
  bool should_complete(int r) override;

  // 重放通过操作编号识别扁平化事件。
  journal::Event create_event(uint64_t op_tid) const override {
    return journal::FlattenEvent(op_tid);
  }

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * FLATTEN_OBJECTS
   *    |
   *    v
   * CRYPTO_FLATTEN
   *    |
   *    v
   * DETACH_CHILD
   *    |
   *    v
   * DETACH_PARENT
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 数据区起始对象号，跳过由加密格式处理的头部对象。
  uint64_t m_start_object_no;
  // 需要检查的重叠对象数量，零表示没有数据区对象要处理。
  uint64_t m_overlap_objects;
  // 借用调用者的进度接收器，供并发调度器上报。
  ProgressContext &m_prog_ctx;

  // 限制同时触发的对象复制数。
  void flatten_objects();
  // 数据阶段成功后才允许处理加密头。
  void handle_flatten_objects(int r);


  // 将加密头的扁平化交给具体格式实现。
  void crypto_flatten();
  // 加密处理失败时保留父子关系。
  void handle_crypto_flatten(int r);

  // 判断能否撤销父端对当前子镜像的登记。
  void detach_child();
  // 容忍子登记已删除，继续处理子端。
  void handle_detach_child(int r);

  // 清除当前镜像头中的父引用。
  void detach_parent();
  // 将父引用解除结果交回请求基类。
  void handle_detach_parent(int r);

};

} // namespace operation
} // namespace librbd

extern template class librbd::operation::FlattenRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_OPERATION_FLATTEN_REQUEST_H
