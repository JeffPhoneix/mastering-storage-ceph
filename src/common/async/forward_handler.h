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

#ifndef CEPH_ASYNC_FORWARD_HANDLER_H
#define CEPH_ASYNC_FORWARD_HANDLER_H

#include <utility>

#include <boost/asio/associator.hpp>

namespace ceph::async {

/**
 * A forwarding completion handler for use with boost::asio.
 *
 * A completion handler wrapper that invokes the handler's operator() as an
 * rvalue, regardless of whether the wrapper is invoked as an lvalue or rvalue.
 * This operation is potentially destructive to the wrapped handler, so is only
 * suitable for single-use handlers.
 *
 * This is useful when combined with bind_handler() and move-only arguments,
 * because executors will always call the lvalue overload of operator().
 *
 * The original Handler's associated allocator and executor are maintained.
 *
 * @see forward_handler
 */
// 适配以左值调用任务的执行端，让内层处理器仍可消费自身。
template <typename Handler>
struct ForwardingHandler {
  // 保存待交付的处理器，调用后不应依赖其原有状态。
  Handler handler;

  // 构造时接管内层对象。
  ForwardingHandler(Handler&& handler)
    : handler(std::move(handler))
  {}

  // 保留调用实参的值类别并以右值调用处理器。
  template <typename ...Args>
  void operator()(Args&& ...args) {
    // 内层为 CompletionHandler 时会选中移动参数元组的重载。
    std::move(handler)(std::forward<Args>(args)...);
  }
};

} // namespace ceph::async

namespace boost::asio {

// forward the handler's associated executor, allocator, cancellation slot, etc
// 查询关联属性时跳过转发层，保留内层执行器和分配器。
template <template <typename, typename> class Associator,
          typename Handler, typename DefaultCandidate>
struct associator<Associator,
    ceph::async::ForwardingHandler<Handler>, DefaultCandidate>
  : Associator<Handler, DefaultCandidate>
{
  // 直接向原处理器查询默认属性。
  static auto get(const ceph::async::ForwardingHandler<Handler>& h) noexcept {
    return Associator<Handler, DefaultCandidate>::get(h.handler);
  }
  // 将显式候选值一起传入原处理器的属性查询。
  static auto get(const ceph::async::ForwardingHandler<Handler>& h,
                  const DefaultCandidate& c) noexcept {
    return Associator<Handler, DefaultCandidate>::get(h.handler, c);
  }
};

} // namespace boost::asio

namespace ceph::async {

/**
 * Returns a single-use completion handler that always forwards on operator().
 *
 * Wraps a completion handler such that it is always invoked as an rvalue. This
 * is necessary when combining executors and bind_handler() with move-only
 * argument types.
 *
 * Example use:
 *
 *   auto callback = [] (std::unique_ptr<int>&& p) {};
 *   auto bound_handler = bind_handler(callback, std::make_unique<int>(5));
 *   auro handler = forward_handler(std::move(bound_handler));
 *
 *   // execute the forwarding handler on an io_context:
 *   boost::asio::io_context context;
 *   boost::asio::post(context, std::move(handler));
 *   context.run();
 *
 * @see ForwardingHandler
 */
// 为一次性完成路径创建能移动内层处理器的包装。
template <typename Handler>
auto forward_handler(Handler&& h)
{
  // 将传入的处理器交给转发对象持有。
  return ForwardingHandler{std::forward<Handler>(h)};
}

} // namespace ceph::async

#endif // CEPH_ASYNC_FORWARD_HANDLER_H
