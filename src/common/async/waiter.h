// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_COMMON_WAITER_H
#define CEPH_COMMON_WAITER_H

#include <condition_variable>
#include <tuple>

#include <boost/asio/async_result.hpp>

#include "include/ceph_assert.h"
#include "include/function2.hpp"

#include "common/ceph_mutex.h"

namespace ceph::async {
namespace detail {
// For safety reasons (avoiding undefined behavior around sequence
// points) std::reference_wrapper disallows move construction. This
// harms us in cases where we want to pass a reference in to something
// that unavoidably moves.
//
// It should not be used generally.
// 让只能接收可移动回调的接口间接调用原等待对象，调用方仍负责其寿命。
template<typename T>
class rvalue_reference_wrapper {
public:
  // types
  // 保留被引用对象的类型，供包装器使用方查询。
  using type = T;

  // 只保存已有对象的真实地址，即使对象重载取址运算符也能定位它。
  rvalue_reference_wrapper(T& r) noexcept
    : p(std::addressof(r)) {}

  // We write our semantics to match those of reference collapsing. If
  // we're treated as an lvalue, collapse to one.

  // 复制包装器后两者仍指向同一等待对象。
  rvalue_reference_wrapper(const rvalue_reference_wrapper&) noexcept = default;
  // 移动只转交指针值，不会搬动含互斥量的等待对象。
  rvalue_reference_wrapper(rvalue_reference_wrapper&&) noexcept = default;

  // assignment
  // 复制赋值改为引用来源所指的对象。
  rvalue_reference_wrapper& operator=(
    const rvalue_reference_wrapper& x) noexcept = default;
  // 移动赋值也不会取得目标对象的所有权。
  rvalue_reference_wrapper& operator=(
    rvalue_reference_wrapper&& x) noexcept = default;

  // 常量包装器可隐式提供原对象的左值引用。
  operator T& () const noexcept {
    return *p;
  }
  // 显式取引用时仍能访问原对象的可变状态。
  T& get() const noexcept {
    return *p;
  }

  // 非常量包装器允许接收方把原对象当作右值使用。
  operator T&& () noexcept {
    return std::move(*p);
  }
  // 这里只转换引用类别，是否移走内容取决于接收方。
  T&& get() noexcept {
    return std::move(*p);
  }

  // 通过常量包装器按左值调用原回调，保留实参的值类别。
  template<typename... Args>
  auto operator()(Args&&... args) const {
    return (*p)(std::forward<Args>(args)...);
  }

  // 非常量调用把目标转为右值，适配只能以右值调用的完成函数。
  template<typename... Args>
  auto operator()(Args&&... args) {
    return std::move(*p)(std::forward<Args>(args)...);
  }

private:
  // 指针不拥有目标，异步调用结束前目标必须保持有效。
  T* p;
};

// 同步等待者共用一套单次通知协议，完成方和消费方以同一把锁交接结果。
class base {
protected:
  // 保护就绪标记和派生类写入、取出结果的临界区。
  ceph::mutex lock = ceph::make_mutex("ceph::async::detail::base::lock");
  // 让阻塞线程在等待回调期间交出互斥量。
  ceph::condition_variable cond;
  // 初始没有结果，回调先到时靠这个标记保留通知。
  bool has_value = false;

  // 基类只销毁同步设施，结果的寿命由各特化管理。
  ~base() = default;

  // 等到回调发布结果，并把已持有的锁交给读取方。
  auto wait_base() {
    // 先与完成方互斥，再决定是否需要睡眠。
    std::unique_lock l(lock);
    // 等待时释放锁，重新拿锁后复查标记，兼容提前完成和虚假唤醒。
    cond.wait(l, [this](){ return has_value; });
    // 调用方保留返回的锁才能把读取与重置放在同一临界区。
    return l;
  }

  // 完成方登记一次通知，返回的锁可继续保护随后写入的结果。
  auto exec_base() {
    // 串行检查上次通知是否已被消费。
    std::unique_lock l(lock);
    // There's no really good way to handle being called twice
    // without being reset.
    // 同一轮第二次回调会触发断言，不能用它覆盖未读结果。
    ceph_assert(!has_value);
    // 先置位让后到的等待方也能发现本次完成。
    has_value = true;
    // 只唤醒一个消费者，持锁写值的重载会在赋值后才允许它取锁。
    cond.notify_one();
    // 将解锁时点交给具体回调，避免有值版本在写入前暴露结果。
    return l;
  }
};
}

// waiter is a replacement for C_SafeCond and friends. It is the
// moral equivalent of a future but plays well with a world of
// callbacks.
// 按回调参数个数选择只等待通知、接收单值或接收元组。
template<typename ...S>
class waiter;

// 无参回调只传递完成事件，不需要结果存储。
template<>
class waiter<> final : public detail::base {
public:
  // 等待一次通知，下一轮回调须等本次重置结束后再发起。
  void wait() {
    // 返回的临时锁在本语句末释放。
    wait_base();
    // 此处已不持锁，调用方需避免下一次回调与清标记并发。
    has_value = false;
  }

  // 无结果需要写入，发出通知后即可释放临时锁。
  void operator()() {
    exec_base();
  }

  // 生成借用当前等待对象的回调，避免复制同步设施。
  auto ref() {
    return detail::rvalue_reference_wrapper(*this);
  }


  // 将借用包装器交给只调用一次的无参函数容器。
  operator fu2::unique_function<void() &&>() {
    return fu2::unique_function<void() &&>(ref());
  }
};

// 单值版本让同步调用者取得回调传回的一个结果，例如消息确认状态码。
template<typename Ret>
class waiter<Ret> final : public detail::base {
  // 按结果类型对齐原始存储，声明时不调用结果类型的构造函数。
  struct alignas(Ret) {
    // 只预留一个结果所需的字节，转为类型指针本身不会调用构造函数。
    std::byte data[sizeof(Ret)];
  } ret;
public:
  // 持锁取出单个结果并清空本轮状态。
  Ret wait() {
    // 保留锁直到移动、析构和标记重置结束。
    auto l = wait_base();
    // 按回调写入时使用的类型访问同一块存储。
    auto r = reinterpret_cast<Ret*>(&ret);
    // 先移出返回值，避免销毁槽内对象后再读取它。
    auto t = std::move(*r);
    // 显式结束槽内对象的寿命，字节数组不会代为析构。
    r->~Ret();
    // 标记已消费，析构等待对象时无需再次清理该值。
    has_value = false;
    return t;
  }

  // 右值回调在通知后继续持锁，直到结果赋值完毕。
  void operator()(Ret&& _ret) {
    // 先登记完成，从这里到函数退出期间消费者仍不能取锁。
    auto l = exec_base();
    // 此处只取得类型指针，后续赋值要求存储中已有处于有效寿命内的对象。
    auto r = reinterpret_cast<Ret*>(&ret);
    // 将可移动结果写入槽位，赋值抛出时这里没有回滚就绪标记。
    *r = std::move(_ret);
  }

  // 常量引用入口允许直接接收回调中的左值结果。
  void operator()(const Ret& _ret) {
    // 沿用同一把锁，确保唤醒的线程在赋值结束后才能读取。
    auto l = exec_base();
    // 复用对齐存储，和右值入口一样没有显式构造步骤。
    auto r = reinterpret_cast<Ret*>(&ret);
    // 转换后仍带常量限定，通常会选择复制赋值。
    *r = std::move(_ret);
  }

  // 返回指向当前单值等待者的借用包装器。
  auto ref() {
    return detail::rvalue_reference_wrapper(*this);
  }

  // 让按值传参的完成接口可以在原对象上交付结果。
  operator fu2::unique_function<void(Ret) &&>() {
    return fu2::unique_function<void(Ret) &&>(ref());
  }

  // 销毁等待者前，调用方须确保不会再有回调访问它。
  ~waiter() {
    // 只有已通知且尚未取走的结果才由此处显式析构。
    if (has_value)
      reinterpret_cast<Ret*>(&ret)->~Ret();
  }
};

// 多参回调把同一次完成的各项结果打包，供调用方一次解包。
template<typename ...Ret>
class waiter final : public detail::base {
  // 这里直接持有元组成员，例如对象枚举的错误码、对象列表和下一游标。
  std::tuple<Ret...> ret;

public:
  // 在同一把锁下取出整组结果，保留回调参数顺序。
  std::tuple<Ret...> wait() {
    using std::tuple;
    // 取得就绪状态后继续持锁，直到返回值构造完成。
    auto l = wait_base();
    // 此处直接返回，下面的显式析构和清标记均不可达，不能据此假定可重复等待。
    return std::move(ret);
    auto r = reinterpret_cast<std::tuple<Ret...>*>(&ret);
    auto t = std::move(*r);
    r->~tuple<Ret...>();
    has_value = false;
    return t;
  }

  // 接收右值实参并在锁内整体赋给结果元组。
  void operator()(Ret&&... _ret) {
    // 持有通知方返回的锁，避免消费者看到部分更新的元组。
    auto l = exec_base();
    // 取出已有元组成员的地址作为赋值目标。
    auto r = reinterpret_cast<std::tuple<Ret...>*>(&ret);
    // 具名参数在表达式中是左值，构成的引用元组不会自动移走各元素。
    *r = std::forward_as_tuple(_ret...);
  }

  // 常量引用重载供不能交出所有权的结果提供方使用。
  void operator()(const Ret&... _ret) {
    // 在发布通知后继续持锁，直到全部元素赋值结束。
    auto l = exec_base();
    // 仍写入同一元组成员，供等待方整体取走。
    auto r = reinterpret_cast<std::tuple<Ret...>*>(&ret);
    // 引用元组只用于本次赋值，结果成员按各自类型接收数据。
    *r = std::forward_as_tuple(_ret...);
  }

  // 借用当前对象，让多参回调写回原等待者。
  auto ref() {
    return detail::rvalue_reference_wrapper(*this);
  }

  // 把多个结果参数原序交给等待对象，函数容器只持有包装器。
  operator fu2::unique_function<void(Ret...) &&>() {
    return fu2::unique_function<void(Ret...) &&>(ref());
  }

  // 此处需留意显式析构与元组成员自动析构的叠加。
  ~waiter() {
    using std::tuple;
    // 多值等待直接返回后标记仍为真，已移出内容的元组也会进入此分支。
    if (has_value)
      // 显式析构不会取消退出析构函数时的成员析构，存在重复析构风险。
      reinterpret_cast<tuple<Ret...>*>(&ret)->~tuple<Ret...>();
  }
};
}

#endif // CEPH_COMMON_WAITER_H
