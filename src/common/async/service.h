// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright contributors to the Ceph project
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include <mutex>
#include <boost/asio/execution_context.hpp>
#include <boost/intrusive/list.hpp>

namespace ceph::async {

// 用专用标签区分同一对象上可能存在的其他侵入式链表。
struct service_tag {};
// 将登记节点嵌入对象，服务无需另外分配或持有对象所有权。
using service_list_base_hook = boost::intrusive::list_base_hook<
    boost::intrusive::tag<service_tag>>;

/// Service for two-phase execution_context shutdown, which breaks ownership
/// cycles between completion handlers and their io objects. Tracks objects
/// which may have outstanding completion handlers, and calls their member
/// function service_shutdown() when the execution_context is shutting down.
/// This member function should destroy any memory associated with its
/// outstanding completion handlers.
///
/// Requirements for IoObject:
/// * Inherits publicly from service_list_base_hook
/// * Has public member function service_shutdown()
/// * Calls add(*this) on construction and remove(*this) on destruction.
// 按执行上下文和对象类型集中登记需要在关闭时释放等待的对象。
template <typename IoObject>
class service : public boost::asio::execution_context::service {
  // 指定按服务专用的基类节点定位对象。
  using base_hook = boost::intrusive::base_hook<service_list_base_hook>;
  // 只串联仍登记的对象，析构路径负责主动摘链。
  boost::intrusive::list<IoObject, base_hook> entries;
  // 串行化正常运行期间的登记和移除。
  std::mutex mutex;

  /// Called by the execution_context on shutdown
  // 关闭遍历没有取登记锁，要求此阶段没有其他线程并发修改链表。
  void shutdown() override {
    // 每轮重新检查链表，因为释放处理器可能引发其他对象析构。
    while (!entries.empty()) {
      // 先保留对象引用供摘链后通知。
      auto& entry = entries.front();
      // 回调可能销毁对象，必须先解除它与链表的关联。
      entries.pop_front();
      // 让对象释放未完成处理器，打破处理器与对象间的持有环。
      entry.service_shutdown();
    }
  }
 public:
  // 让 Asio 按当前服务特化查找实例。
  using key_type = service;
  // 每种对象类型使用独立的服务标识。
  static inline boost::asio::execution_context::id id;

  // 将关闭回调归属到创建服务的执行上下文。
  explicit service(boost::asio::execution_context& ctx)
      : boost::asio::execution_context::service(ctx) {}

  /// Register an io object for notification of service_shutdown()
  // 对象构造时登记一次，节点须尚未链接。
  void add(IoObject& entry) {
    // 与其他对象的登记和析构共用一把锁。
    auto lock = std::scoped_lock{mutex};
    // 链接对象自身的节点，无需复制对象。
    entries.push_back(entry);
  }
  /// Unregister an object
  // 析构时撤销尚未由关闭流程取走的登记。
  void remove(IoObject& entry) {
    // 将检查链接状态和移除合为一次临界区。
    auto lock = std::scoped_lock{mutex};
    // 关闭回调触发析构时当前对象可能已被摘下。
    if (entry.is_linked()) {
      // 通过嵌入节点直接定位并移除，不释放对象。
      entries.erase(entries.iterator_to(entry));
    }
    // else: already removed by shutdown() or a previous remove()
  }
};

} // namespace ceph::async
