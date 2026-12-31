// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IMAGE_TYPE_TRAITS_H
#define CEPH_LIBRBD_IMAGE_TYPE_TRAITS_H

namespace librbd {

// 删除请求只需声明队列指针，这里无需引入队列实现。
namespace asio { struct ContextWQ; }

namespace image {

// 按镜像上下文类型集中选择镜像请求依赖的工作队列类型。
template <typename ImageCtxT>
struct TypeTraits {
  // RemoveRequest 用此别名接收调度异步操作的队列。
  typedef asio::ContextWQ ContextWQ;
};

} // namespace image
} // namespace librbd

#endif // CEPH_LIBRBD_IMAGE_TYPE_TRAITS_H
