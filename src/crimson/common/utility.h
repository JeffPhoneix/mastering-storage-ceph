// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#pragma once

#include <type_traits>

#include <seastar/core/metrics_api.hh>

namespace _impl {
  // 让失败条件依赖模板参数，只有实例化拒绝移动的重载时才触发断言。
  template <class T> struct always_false : std::false_type {};
};

// 允许可修改的左值通过检查，实际移动仍由调用方完成。
template <class T>
void assert_moveable(T& t) {
    // It's fine
}
// 常量左值或无法绑定到普通左值引用的临时量会落到此重载。
template <class T>
void assert_moveable(const T& t) {
    // 在编译期指出捕获值无法按预期移出，例如回调遗漏 mutable 时。
    static_assert(_impl::always_false<T>::value, "unable to move-out from T");
}

namespace internal {

// 用编译期下标把元组展开为一次成员函数调用的实参列表。
template <typename Obj, typename Method, typename ArgTuple, size_t... I>
static auto _apply_method_to_tuple(
  Obj &obj, Method method, ArgTuple &&tuple,
  std::index_sequence<I...>) {
  // 按原次序取出各项并保留其值类别，让目标方法可以接收移交的参数。
  return (obj.*method)(std::get<I>(std::forward<ArgTuple>(tuple))...);
}

}

// 供阻塞事件回调和跨核代理调用成员方法，执行分片由外层调用者选定。
template <typename Obj, typename Method, typename ArgTuple>
auto apply_method_to_tuple(Obj &obj, Method method, ArgTuple &&tuple) {
  // 直接对推导出的类型求元组长度，调用点传入临时元组或移走已保存的元组。
  constexpr auto tuple_size = std::tuple_size_v<ArgTuple>;
  // 转发元组并返回方法结果，若结果是 future 则由上层继续等待。
  return internal::_apply_method_to_tuple(
    obj, method, std::forward<ArgTuple>(tuple),
    // 生成从零到长度减一的下标，空元组对应无参方法。
    std::make_index_sequence<tuple_size>());
}

inline double get_reactor_utilization() {
  auto &value_map = seastar::metrics::impl::get_value_map();
  auto found = value_map.find("reactor_utilization");
  assert(found != value_map.end());
  auto &[full_name, metric_family] = *found;
  std::ignore = full_name;
  assert(metric_family.size() == 1);
  const auto& [labels, metric] = *metric_family.begin();
  std::ignore = labels;
  auto value = (*metric)();
  return value.d();
}
