// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CACHE_UTILS_H
#define CEPH_CACHE_UTILS_H

#include "include/rados/librados.hpp"
#include "include/Context.h"

namespace ceph {
namespace immutable_obj_cache {
namespace detail {

// 将集群异步完成通知转成指定对象的整数结果回调。
template <typename T, void(T::*MF)(int)>
void rados_callback(rados_completion_t c, void *arg) {
  // 还原创建完成对象时传入的上下文指针。
  T *obj = reinterpret_cast<T*>(arg);
  // 取得操作最终结果，读取成功时为字节数，失败时为负错误码。
  int r = rados_aio_get_return_value(c);
  // 把结果交给成员函数，默认完成路径可能销毁上下文。
  (obj->*MF)(r);
}

}  // namespace detail

// 创建提交者持有的完成对象，默认把结果交给上下文的完成入口。
template <typename T, void(T::*MF)(int)=&T::complete>
librados::AioCompletion *create_rados_callback(T *obj) {
  // 将上下文作为不透明参数保留到集群操作完成。
  return librados::Rados::aio_create_completion(
    obj, &detail::rados_callback<T, MF>);
}

}  // namespace immutable_obj_cache
}  // namespace ceph
#endif  // CEPH_CACHE_UTILS_H
