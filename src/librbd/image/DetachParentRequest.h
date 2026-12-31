// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IMAGE_DETACH_PARENT_REQUEST_H
#define CEPH_LIBRBD_IMAGE_DETACH_PARENT_REQUEST_H

#include "include/int_types.h"
#include "include/buffer.h"
#include "include/rados/librados.hpp"
#include "librbd/Types.h"

class Context;

namespace librbd {

class ImageCtx;

namespace image {

// 解除子镜像头中的父关系，父端子项由独立请求维护。
template <typename ImageCtxT = ImageCtx>
class DetachParentRequest {
public:
  // 创建借用子镜像上下文的一次性请求。
  static DetachParentRequest* create(ImageCtxT& image_ctx, Context* on_finish) {
    return new DetachParentRequest(image_ctx, on_finish);
  }

  // 保存写入目标和最终完成通知。
  DetachParentRequest(ImageCtxT& image_ctx, Context* on_finish)
    : m_image_ctx(image_ctx), m_on_finish(on_finish) {
  }

  // 启动解除流程，允许父关系已经不存在。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |    * * * * * *
   *    |    *         * -EOPNOTSUPP
   *    v    v         *
   * DETACH_PARENT * * *
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 子镜像提供待更新的头对象及其元数据池。
  ImageCtxT& m_image_ctx;
  // 供扁平化或深复制流程接收解除结果。
  Context* m_on_finish;

  // 首次尝试新版接口，降级后不再重试。
  bool m_legacy_parent = false;

  // 提交一次与当前协议匹配的头对象操作。
  void detach_parent();
  // 处理不支持新接口及关联缺失的应答。
  void handle_detach_parent(int r);

  // 通知上层并回收本请求。
  void finish(int r);

};

} // namespace image
} // namespace librbd

extern template class librbd::image::DetachParentRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_IMAGE_DETACH_PARENT_REQUEST_H
