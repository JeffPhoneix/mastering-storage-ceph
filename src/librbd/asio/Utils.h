// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_ASIO_UTILS_H
#define CEPH_LIBRBD_ASIO_UTILS_H

#include "include/Context.h"
#include "include/rados/librados_fwd.hpp"
#include <boost/system/error_code.hpp>

namespace librbd {
namespace asio {
namespace util {

// 将只接收错误码的异步完成通知转交给提供 complete(int) 的对象。
template <typename T>
auto get_context_adapter(T&& t) {
  // 将句柄移入闭包，若传入裸指针，调用方仍须确保目标活到回调执行时。
  return [t = std::move(t)](boost::system::error_code ec) {
      // 仅取错误数值并取反，成功仍为零，正的 errno 转为负值。
      t->complete(-ec.value());
    };
}

// 让对象读写等请求用整数结果接收 Asio 通知，由请求自身决定是否回退或重试。
template <typename T>
auto get_callback_adapter(T&& t) {
  // 即使传入左值，也会尝试将回调移入闭包，供异步操作结束时调用。
  return [t = std::move(t)](boost::system::error_code ec, auto&& ... args) {
      // 只把首参换成取反后的错误数值，其余结果保留原值类别并按原顺序转发。
      t(-ec.value(), std::forward<decltype(args)>(args)...);
    };
}

} // namespace util
} // namespace asio
} // namespace librbd

#endif // CEPH_LIBRBD_ASIO_UTILS_H
