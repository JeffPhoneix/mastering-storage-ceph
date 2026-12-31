// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "boost/intrusive_ptr.hpp"

// Ref 通过对象自身的引用计数延长生命周期，具体计数策略由被引用类型决定。
template<typename T> using Ref = boost::intrusive_ptr<T>;

// Forward-declare intrusive_ptr ADL functions for PG in its own namespace.
// Required by Boost 1.89+ constexpr intrusive_ptr — with constexpr,
// ordinary unqualified lookup at the template definition point takes
// precedence over ADL.  Since boost/intrusive_ptr.hpp is included early
// (via Seastar headers), we place the declarations in crimson::osd so
// that ADL on crimson::osd::PG* finds them.
namespace crimson::osd {
// 先声明 PG，持有 Ref<PG> 的接口无需在这里引入完整的 PG 定义。
class PG;
// 把增引用入口放在 PG 所在命名空间，供异步回调复制 PG 引用时按实参查找。
void intrusive_ptr_add_ref(const PG* p) noexcept;
// 释放引用也转交给 pg.h 中的非线程安全计数器，引用本身不提供跨分片同步。
void intrusive_ptr_release(const PG* p) noexcept;
} // namespace crimson::osd
