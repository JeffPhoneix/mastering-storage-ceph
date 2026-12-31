// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IMAGE_ATTACH_PARENT_REQUEST_H
#define CEPH_LIBRBD_IMAGE_ATTACH_PARENT_REQUEST_H

#include "include/int_types.h"
#include "include/buffer.h"
#include "include/rados/librados.hpp"
#include "librbd/Types.h"

class Context;

namespace librbd {

class ImageCtx;

namespace image {

// 将父快照及重叠范围写入子镜像头，反向登记由调用方另行安排。
template <typename ImageCtxT = ImageCtx>
class AttachParentRequest {
public:
  // 创建单次请求，子镜像须存活到完成回调。
  static AttachParentRequest* create(ImageCtxT& image_ctx,
                                     const cls::rbd::ParentImageSpec& pspec,
                                     uint64_t parent_overlap,
                                     bool reattach,
                                     Context* on_finish) {
    return new AttachParentRequest(image_ctx, pspec, parent_overlap, reattach,
                                   on_finish);
  }

  // 复制父规格，使兼容转换不改变调用方的原值。
  AttachParentRequest(ImageCtxT& image_ctx,
                      const cls::rbd::ParentImageSpec& pspec,
                      uint64_t parent_overlap, bool reattach,
                      Context* on_finish)
    : m_image_ctx(image_ctx), m_parent_image_spec(pspec),
      m_parent_overlap(parent_overlap), m_reattach(reattach),
      m_on_finish(on_finish) {
  }

  // 异步写入并在最终应答后自行销毁。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |    * * * * * *
   *    |    *         * -EOPNOTSUPP
   *    v    v         *
   * ATTACH_PARENT * * *
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 借用待建立父关系的子镜像。
  ImageCtxT& m_image_ctx;
  // 父池、命名空间、镜像和快照共同定位继承来源。
  cls::rbd::ParentImageSpec m_parent_image_spec;
  // 从镜像起点计算的父子重叠字节数。
  uint64_t m_parent_overlap;
  // 迁移替换原关联时为真，要求服务端支持重挂语义。
  bool m_reattach;
  // 接收最终写入结果的外层回调。
  Context* m_on_finish;

  // 初次使用新接口，仅在允许降级时置真。
  bool m_legacy_parent = false;

  // 用当前协议组装一次头对象写操作。
  void attach_parent();
  // 判断能否改用旧接口，或返回本次写入结果。
  void handle_attach_parent(int r);

  // 结束所有尝试并通知调用方。
  void finish(int r);

};

} // namespace image
} // namespace librbd

extern template class librbd::image::AttachParentRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_IMAGE_ATTACH_PARENT_REQUEST_H
