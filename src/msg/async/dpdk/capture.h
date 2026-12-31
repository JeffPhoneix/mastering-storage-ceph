// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2015 XSky <haomai@xsky.com>
 *
 * Author: Haomai Wang <haomaiwang@gmail.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_MSG_DPDK_CAPTURE_H
#define CEPH_MSG_DPDK_CAPTURE_H

#include <utility>

// 把一个预绑定参数和可调用对象组合为回调。
template <typename T, typename F>
class capture_impl {
  // 左值推导为引用时，原对象须存活到回调使用结束。
  T x;
  // 保存函数对象或其引用，具体取决于转发时的类型。
  F f;
 public:
  // 禁止通过复制包装器重复持有捕获状态。
  capture_impl(capture_impl &) = delete;
  // 按实参值类别初始化两个成员。
  capture_impl( T && x, F && f )
      : x{std::forward<T>(x)}, f{std::forward<F>(f)}
  {}

  // 调用时把捕获成员作为首个左值参数，后续参数保持原值类别。
  template <typename ...Ts> auto operator()( Ts&&...args )
  -> decltype(f( x, std::forward<Ts>(args)... ))
  {
    return f( x, std::forward<Ts>(args)... );
  }

  // 常量包装器要求函数能接受相应的成员访问类型。
  template <typename ...Ts> auto operator()( Ts&&...args ) const
  -> decltype(f( x, std::forward<Ts>(args)... ))
  {
    return f( x, std::forward<Ts>(args)... );
  }
};

// 从调用实参推导捕获类型，右值可移入返回的包装器。
template <typename T, typename F>
capture_impl<T,F> capture( T && x, F && f ) {
  return capture_impl<T,F>(
      std::forward<T>(x), std::forward<F>(f) );
}

#endif //CEPH_MSG_DPDK_CAPTURE_H
