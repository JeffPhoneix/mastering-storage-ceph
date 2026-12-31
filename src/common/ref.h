// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef COMMON_REF_H
#define COMMON_REF_H

#include <boost/intrusive_ptr.hpp>

namespace ceph {
// 可写引用通过对象自身的引用计数钩子维持生命周期。
template<typename T> using ref_t = boost::intrusive_ptr<T>;
// 只读引用同样持有对象，只限制经此指针进行的访问。
template<typename T> using cref_t = boost::intrusive_ptr<const T>;
// 保留源引用并为非空结果增持一次，向下转换要求调用者确认实际类型。
template<class T, class U>
ref_t<T> ref_cast(const ref_t<U>& r) noexcept {
  return static_cast<T*>(r.get());
}
// 右值重载接管源引用，适合直接转换连接返回的临时会话引用。
template<class T, class U>
ref_t<T> ref_cast(ref_t<U>&& r) noexcept {
  // 分离指针时不减计数，构造时传入假值避免对同一份引用再次计数。
  return {static_cast<T*>(r.detach()), false};
}
// 转换只读引用时保留常量限定，原引用仍然有效。
template<class T, class U>
cref_t<T> ref_cast(const cref_t<U>& r) noexcept {
  return static_cast<const T*>(r.get());
}
// 从可写引用增持一份只读视图，不改变原持有者的权限。
template<class T, class U>
cref_t<T> cref_cast(const ref_t<U>& r) noexcept {
  return static_cast<const T*>(r.get());
}
// 只读源也可显式选择只读目标类型，转换不检查动态类型。
template<class T, class U>
cref_t<T> cref_cast(const cref_t<U>& r) noexcept {
  return static_cast<const T*>(r.get());
}
// 转发构造参数，要求新对象已经带有供返回值接管的初始引用。
template<class T, typename... Args>
ceph::ref_t<T> make_ref(Args&&... args) {
  // 禁止构造智能指针时再次加一，否则最后一个持有者退出后仍会多留一份引用。
  return {new T(std::forward<Args>(args)...), false};
}
}

// Friends cannot be partial specializations: https://en.cppreference.com/w/cpp/language/friend
// 授予工厂模板访问非公开构造函数的权限，友元声明覆盖整个函数模板。
#define FRIEND_MAKE_REF(C) \
template<class T, typename... Args> friend ceph::ref_t<T> ceph::make_ref(Args&&... args)

#endif
