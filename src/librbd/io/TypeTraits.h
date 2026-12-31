// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IO_TYPE_TRAITS_H
#define CEPH_LIBRBD_IO_TYPE_TRAITS_H

#include "common/Timer.h"

namespace librbd {
namespace io {

// 按上下文类型集中选择对象调度器依赖的定时器类型。
template <typename IoCtxT>
struct TypeTraits {
  // 默认沿用全局 SafeTimer，实例和配套锁由镜像上下文提供。
  typedef ::SafeTimer SafeTimer;
};

} // namespace io
} // namespace librbd

#endif // CEPH_LIBRBD_IO_TYPE_TRAITS_H
