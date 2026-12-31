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

#include "PyObjectRef.h"

#include "include/ceph_assert.h"

namespace {
// 在触碰非空对象的引用计数前核对当前解释器线程状态。
void assert_gil() {
  // PyGILState_Check() is unreliable after subinterpreters have been created.
  // 读取已绑定的状态，此检查不会替调用者获取解释器锁。
  auto* state = PyThreadState_Get();
  // 要求状态所记录的线程与执行引用操作的线程一致。
  ceph_assert(state->thread_id == PyThread_get_thread_ident());
}
}

// 非空句柄销毁或被覆盖时归还它拥有的那一份引用。
void PyObjectRef::Decref::operator()(PyObject* object) const noexcept {
  assert_gil();
  // 若这是最后一个引用，递减操作可能立即执行对象析构。
  Py_DECREF(object);
}

// 让缓存命中者与缓存独立持有同一个对象。
PyObjectRef PyObjectRef::clone() const & noexcept {
  // 空句柄无需访问解释器即可复制其空状态。
  if (!object) {
    return {};
  }
  // 在当前线程状态通过核验后才能增加计数。
  assert_gil();
  Py_INCREF(object.get());
  // 新句柄接管刚增加的引用，源句柄仍然有效。
  return PyObjectRef(object.get());
}

// 接管 Python 接口返回的新引用，不重复增加计数。
PyObjectRef PyObjectRef::adopt_new_reference(PyObject* object) noexcept {
  // 空结果直接封装，保留调用方需要处理的异常状态。
  if (object) {
    assert_gil();
  }
  return PyObjectRef(object);
}
