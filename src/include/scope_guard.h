// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef SCOPE_GUARD
#define SCOPE_GUARD

#include <type_traits>
#include <utility>

// 将清理动作绑定到局部对象寿命，提前返回和异常展开都会经过析构。
template <typename F>
class scope_guard {
public:
  // 需要保存构造结果，否则临时守卫在当前完整表达式结束时就执行。
  [[nodiscard("Unassigned scope guards will execute immediately")]]
  explicit scope_guard(F f) : f(std::move(f)) {}
  // 在成员位置直接构造动作，避免先生成再移动一个函数对象。
  template <typename... Args>
  [[nodiscard("Unassigned scope guards will execute immediately")]]
  scope_guard(std::in_place_t, Args&&... args) : f(std::forward<Args>(args)...) {}
  // 禁止复制守卫，避免两个析构函数重复归还同一资源。
  scope_guard(const scope_guard&) = delete;
  scope_guard& operator=(const scope_guard&) = delete;
  // 离开作用域时依据最后一次撤销决定执行清理。
  // 例如 OSD 收到不匹配的快照回复提前返回时，守卫仍会归还消息引用。
  ~scope_guard() {
    // 成功路径已接管资源时可提前撤销，其他路径默认执行。
    if (active) {
      // 以右值调用，允许清理动作消费自己持有的资源。
      std::move(f)(); // Support at-most-once functions
    }
  }
  // Keep the action from running, e.g. once the operation it would undo
  // has succeeded.
  // 仅取消调用，动作对象及其捕获值仍会随守卫析构。
  void dismiss() noexcept {
    active = false;
  }
private:
  // 按值保存动作，空类型可与其他成员共用存储。
  [[no_unique_address]] F f;
  // 默认承担清理责任，撤销后没有重新启用入口。
  bool active = true;
};

// 工厂去除引用后保存可调用对象，引用捕获的外部对象仍须活到清理时。
template <typename F>
[[nodiscard("Unassigned scope guards will execute immediately")]]
scope_guard<std::decay_t<F>> make_scope_guard(F&& f) {
  return scope_guard<std::decay_t<F>>(std::forward<F>(f));
}

#endif
