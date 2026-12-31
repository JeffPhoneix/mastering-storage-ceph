// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2018 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#ifndef CEPH_ASYNC_BIND_HANDLER_H
#define CEPH_ASYNC_BIND_HANDLER_H

#include <tuple>
#include <boost/asio/associator.hpp>

namespace ceph::async {

/**
 * A bound completion handler for use with boost::asio.
 *
 * A completion handler wrapper that allows a tuple of arguments to be forwarded
 * to the original Handler. This is intended for use with boost::asio functions
 * like defer(), dispatch() and post() which expect handlers which are callable
 * with no arguments.
 *
 * The original Handler's associated allocator and executor are maintained.
 *
 * @see bind_handler
 */
// 把一次完成所需的处理器和实参封装为无参调用对象。
template <typename Handler, typename Tuple>
struct CompletionHandler {
  // 持有真正接收完成结果的处理器。
  Handler handler;
  // 保存待展开的实参，生命周期随包装对象延长。
  Tuple args;

  // 同时接管处理器和参数元组，避免排队时借用局部元组。
  CompletionHandler(Handler&& handler, Tuple&& args)
    : handler(std::move(handler)),
      args(std::move(args))
  {}

  // 左值调用按可修改的左值展开，保留已绑定参数。
  void operator()() & {
    std::apply(handler, args);
  }
  // 常量包装只向处理器提供常量元组视图。
  void operator()() const & {
    std::apply(handler, args);
  }
  // 右值调用允许处理器接管只能移动的结果。
  void operator()() && {
    // 同时转发处理器与实参的右值属性。
    std::apply(std::move(handler), std::move(args));
  }
};

} // namespace ceph::async

namespace boost::asio {

// forward the handler's associated executor, allocator, cancellation slot, etc
// 让 Asio 透过参数包装查询原处理器的执行器、分配器等属性。
template <template <typename, typename> class Associator,
          typename Handler, typename Tuple, typename DefaultCandidate>
struct associator<Associator,
    ceph::async::CompletionHandler<Handler, Tuple>, DefaultCandidate>
  : Associator<Handler, DefaultCandidate>
{
  // 未提供候选值时沿用原处理器的默认查询。
  static auto get(const ceph::async::CompletionHandler<Handler, Tuple>& h) noexcept {
    return Associator<Handler, DefaultCandidate>::get(h.handler);
  }
  // 有候选值时将其传到底层，避免丢失调用方指定的后备执行器。
  static auto get(const ceph::async::CompletionHandler<Handler, Tuple>& h,
                  const DefaultCandidate& c) noexcept {
    return Associator<Handler, DefaultCandidate>::get(h.handler, c);
  }
};

} // namespace boost::asio

namespace ceph::async {

/**
 * Returns a wrapped completion handler with bound arguments.
 *
 * Binds the given arguments to a handler, and returns a CompletionHandler that
 * is callable with no arguments. This is similar to std::bind(), except that
 * all arguments must be provided. Move-only argument types are supported as
 * long as the CompletionHandler's 'operator() &&' overload is used, i.e.
 * std::move(handler)().
 *
 * Example use:
 *
 *   // bind the arguments (5, "hello") to a callback lambda:
 *   auto callback = [] (int a, std::string b) {};
 *   auto handler = bind_handler(callback, 5, "hello");
 *
 *   // execute the bound handler on an io_context:
 *   boost::asio::io_context context;
 *   boost::asio::post(context, std::move(handler));
 *   context.run();
 *
 * @see CompletionHandler
 */
// 将带参数的完成调用转换为可直接投递的无参任务。
template <typename Handler, typename ...Args>
auto bind_handler(Handler&& h, Args&& ...args)
{
  // 转发处理器，普通实参按值保存，显式引用包装仍引用原对象。
  return CompletionHandler{std::forward<Handler>(h),
                           std::make_tuple(std::forward<Args>(args)...)};
}

} // namespace ceph::async

#endif // CEPH_ASYNC_BIND_HANDLER_H
