// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "include/buffer.h"
#include "include/buffer_raw.h"

namespace ceph::buffer_instrumentation {

// this is nothing more than an intermediary for a class hierarchy which
// can placed between a user's custom raw and the `ceph::buffer::raw` to
// detect whether a given `ceph::buffer::ptr` instance wraps a particular
// raw's implementation (via `dynamic_cast` or `typeid`).
//
// users are supposed to define marker type (e.g. `class my_marker{}`).
// this marker. i
// 每种标记形成独立的基类类型，块设备的大页映射可借此保留分配来源。
template <class MarkerT>
struct instrumented_raw : public ceph::buffer::raw {
  // 沿用 raw 的地址、字节数和内存池记账，映射回收仍由派生类析构负责。
  using raw::raw;
};

// 通过 ptr 的受保护成员查看底层实现，切片偏移不影响类型判断。
struct instrumented_bptr : public ceph::buffer::ptr {
  // 返回借用的只读指针，调用者需另行保持底层引用存活。
  const ceph::buffer::raw* get_raw() const {
    // 空视图也可能没有控制块，直接保留空指针供下方转换。
    return _raw;
  }

  // 检查当前控制块的继承链中是否有指定标记。
  template <class MarkerT>
  bool is_raw_marked() const {
    // 空指针和标记不匹配都返回假，不能据此推断实际地址是否对齐。
    return dynamic_cast<const instrumented_raw<MarkerT>*>(get_raw()) != nullptr;
  }
};

} // namespace ceph::buffer_instrumentation
