// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 */
#pragma once

#include <Python.h>
#include <memory>

// Each handle owns one Python reference. Adoption, cloning and destruction
// require the GIL; moving a handle transfers ownership without changing refcounts.
// Raw pointers enter only through the explicit C API adoption boundary.
// 用可移动句柄表示一个 Python 强引用，缓存与调用者分别持有自己的份额。
class [[nodiscard]] PyObjectRef {
  // 以递减引用计数代替直接删除 Python 对象。
  struct Decref {
    // 调用时必须已进入持有解释器锁的线程上下文。
    void operator()(PyObject* object) const noexcept;
  };
  // 独占一份引用，对象本身仍可由其他句柄共享。
  std::unique_ptr<PyObject, Decref> object;
  // 限制原始指针入口，避免把借用指针隐式变成拥有引用。
  explicit PyObjectRef(PyObject* object) noexcept : object(object) {}

public:
  // 空句柄可表达缓存未命中或底层接口失败。
  PyObjectRef() noexcept = default;
  // 禁止隐式复制，分享对象需显式增加引用计数。
  PyObjectRef(const PyObjectRef&) = delete;
  PyObjectRef& operator=(const PyObjectRef&) = delete;
  // 移动构造转移现有引用，源句柄随之置空。
  PyObjectRef(PyObjectRef&&) noexcept = default;
  // 移动赋值可能释放目标原有引用，此时仍需解释器锁。
  PyObjectRef& operator=(PyObjectRef&&) noexcept = default;

  // Consume a new reference returned by the C API, including nullptr on error.
  // No INCREF occurs here: passing a non-owning pointer violates this contract.
  // 接收调用方移交的新引用，包括失败时的空指针。
  static PyObjectRef adopt_new_reference(PyObject* object) noexcept;
  // 仅检查是否持有对象，不调用 Python 真值协议。
  explicit operator bool() const noexcept { return bool(object); }
  // 返回借用指针，使用期间须让拥有者保持有效。
  PyObject* get() const & noexcept { return object.get(); }
  // 禁止从即将析构的临时句柄借出指针。
  PyObject* get() const && = delete;
  // 为同一对象增加一份可独立释放的引用。
  PyObjectRef clone() const & noexcept;
  // 临时句柄不能调用克隆接口。
  PyObjectRef clone() const && = delete;
  // 持解释器锁时可提前释放引用并清空句柄。
  void reset() noexcept { object.reset(); }
  // 消耗句柄并把现有引用交还 Python，句柄析构不再递减计数。
  [[nodiscard]] PyObject* into_python() && noexcept { return object.release(); }
};
