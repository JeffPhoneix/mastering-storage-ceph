// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

// Derived from:
/* uses_allocator.h                  -*-C++-*-
 *
 * Copyright (C) 2016 Pablo Halpern <phalpern@halpernwightsoftware.com>
 * Distributed under the Boost Software License - Version 1.0
 */
// Downloaded from https://github.com/phalpern/uses-allocator.git

#pragma once

#include <memory>
#include <tuple>
#include <type_traits>
#include <utility>

namespace ceph {

namespace internal {
// 按索引依次取出元组元素，保留各参数的引用和值类别来构造目标对象。
template <class T, class Tuple, std::size_t... Indexes>
T make_from_tuple_imp(Tuple&& t, std::index_sequence<Indexes...>)
{
  return T(std::get<Indexes>(std::forward<Tuple>(t))...);
}
} // namespace internal

// 将一组已排好顺序的构造参数展开为一次构造调用。
template<class T, class Tuple>
T make_from_tuple(Tuple&& args_tuple)
{
    using namespace internal;
    // 去除元组自身的引用和限定符，再按元素个数生成从零开始的索引。
    using Indices = std::make_index_sequence<std::tuple_size_v<
                                               std::decay_t<Tuple>>>;
    // 转发原元组，使右值元素仍有机会被移动。
    return make_from_tuple_imp<T>(std::forward<Tuple>(args_tuple), Indices{});
}

////////////////////////////////////////////////////////////////////////

// Forward declaration
// 返回供构造函数立即使用的参数元组，引用不会延长分配器或实参的寿命。
template <class T, class Alloc, class... Args>
auto uses_allocator_construction_args(const Alloc& a, Args&&... args);

namespace internal {

// 普通类型按标准特征判断是否接受给定分配器。
template <class T, class A>
struct has_allocator : std::uses_allocator<T, A> { };

// Specialization of `has_allocator` for `std::pair`
// 键值对任一成员需要分配器就要拆开构造，嵌套的键值对递归判断。
template <class T1, class T2, class A>
struct has_allocator<std::pair<T1, T2>, A>
  : std::integral_constant<bool, has_allocator<T1, A>::value ||
                                 has_allocator<T2, A>::value>
{
};

// 把编译期布尔值包装成可参与重载选择的类型。
template <bool V> using boolean_constant = std::integral_constant<bool, V>;

// 默认按单个对象准备构造参数。
template <class T> struct is_pair : std::false_type { };

// 仅匹配标准二元组特化，允许两侧采用不同的构造约定。
template <class T1, class T2>
struct is_pair<std::pair<T1, T2>> : std::true_type { };

// Return a tuple of arguments appropriate for uses-allocator construction
// with allocator `Alloc` and ctor arguments `Args`.
// This overload is handles types for which `has_allocator<T, Alloc>` is false.
// 目标及其成员都不使用该分配器时，保留调用方传入的参数顺序。
template <class T, class Unused1, class Unused2, class Alloc, class... Args>
auto uses_allocator_args_imp(Unused1      /* is_pair */,
                             std::false_type   /* has_allocator */,
                             Unused2      /* uses prefix allocator arg */,
                             const Alloc& /* ignored */,
                             Args&&... args)
{
    // Allocator is ignored
    // 元组中保存转发引用，此处还没有构造目标对象。
    return std::forward_as_tuple(std::forward<Args>(args)...);
}

// Return a tuple of arguments appropriate for uses-allocator construction
// with allocator `Alloc` and ctor arguments `Args`.
// This overload handles non-pair `T` for which `has_allocator<T, Alloc>` is
// true and constructor `T(allocator_arg_t, a, args...)` is valid.
// 普通类型支持前置分配器时，优先匹配带 allocator_arg 标记的构造函数。
template <class T, class Alloc, class... Args>
auto uses_allocator_args_imp(std::false_type /* is_pair */,
                             std::true_type  /* has_allocator */,
                             std::true_type  /* uses prefix allocator arg */,
                             const Alloc& a,
                             Args&&... args)
{
    // Allocator added to front of argument list, after `allocator_arg`.
  // 标记按值存放，分配器按常量引用借用，原参数依次跟在后面。
  return std::tuple<std::allocator_arg_t, const Alloc&,
                    Args&&...>(std::allocator_arg, a, std::forward<Args>(args)...);
}

// Return a tuple of arguments appropriate for uses-allocator construction
// with allocator `Alloc` and ctor arguments `Args`.
// This overload handles non-pair `T` for which `has_allocator<T, Alloc>` is
// true and constructor `T(allocator_arg_t, a, args...)` NOT valid.
// This function will produce invalid results unless `T(args..., a)` is valid.
// 需要分配器却不支持前置形式时，目标必须能接受末尾追加的分配器。
template <class T1, class Alloc, class... Args>
auto uses_allocator_args_imp(std::false_type /* is_pair */,
                             std::true_type  /* has_allocator */,
                             std::false_type /* prefix allocator arg */,
                             const Alloc& a,
                             Args&&... args)
{
    // Allocator added to end of argument list
    // 在原实参后附上分配器引用，实际构造时才使用。
    return std::forward_as_tuple(std::forward<Args>(args)..., a);
}

// Return a tuple of arguments appropriate for uses-allocator construction
// with allocator `Alloc` and ctor arguments `Args`.
// This overload handles specializations of `T` = `std::pair` for which
// `has_allocator<T, Alloc>` is true for either or both of the elements and
// piecewise_construct arguments are passed in.
// 分段构造时分别展开两侧参数，让每个成员独立决定是否接收分配器。
template <class T, class Alloc, class Tuple1, class Tuple2>
auto uses_allocator_args_imp(std::true_type  /* is_pair */,
                             std::true_type  /* has_allocator */,
                             std::false_type /* prefix allocator arg */,
                             const Alloc& a,
                             std::piecewise_construct_t,
                             Tuple1&& x, Tuple2&& y)
{
    // 用目标成员类型选构造方式，源参数类型可以与之不同。
    using T1 = typename T::first_type;
    using T2 = typename T::second_type;

    // 外层元组保留分段构造标记和两组参数，不提前生成中间成员对象。
    return std::make_tuple(
      std::piecewise_construct,
      // 展开第一组参数，递归选择首成员的分配器位置。
      std::apply([&a](auto&&... args1) -> auto {
                   return uses_allocator_construction_args<T1>(
                     a, std::forward<decltype(args1)>(args1)...);
                 }, std::forward<Tuple1>(x)),
      // 第二组独立分派，即便首成员忽略分配器也可在此使用。
      std::apply([&a](auto&&... args2) -> auto {
                   return uses_allocator_construction_args<T2>(
                     a, std::forward<decltype(args2)>(args2)...);
                 }, std::forward<Tuple2>(y))
      );
}

// Return a tuple of arguments appropriate for uses-allocator construction
// with allocator `Alloc` and ctor arguments `Args`.
// This overload handles specializations of `T` = `std::pair` for which
// `has_allocator<T, Alloc>` is true for either or both of the elements and
// no other constructor arguments are passed in.
// 无业务参数时两侧都从空元组开始，仍允许成员仅凭分配器构造。
template <class T, class Alloc>
auto uses_allocator_args_imp(std::true_type  /* is_pair */,
                             std::true_type  /* has_allocator */,
                             std::false_type /* prefix allocator arg */,
                             const Alloc& a)
{
    // using T1 = typename T::first_type;
    // using T2 = typename T::second_type;

    // return std::make_tuple(
    //     piecewise_construct,
    //     uses_allocator_construction_args<T1>(a),
    //     uses_allocator_construction_args<T2>(a));
  // 转入统一的分段构造入口，避免把分配器直接传给 pair。
  return uses_allocator_construction_args<T>(a, std::piecewise_construct,
                                             std::tuple<>{}, std::tuple<>{});
}

// Return a tuple of arguments appropriate for uses-allocator construction
// with allocator `Alloc` and ctor arguments `Args`.
// This overload handles specializations of `T` = `std::pair` for which
// `has_allocator<T, Alloc>` is true for either or both of the elements and
// a single argument of type const-lvalue-of-pair is passed in.
// 从常量左值构造时分别借用源对象的两个成员。
template <class T, class Alloc, class U1, class U2>
auto uses_allocator_args_imp(std::true_type  /* is_pair */,
                             std::true_type  /* has_allocator */,
                             std::false_type /* prefix allocator arg */,
                             const Alloc& a,
                             const std::pair<U1, U2>& arg)
{
    // using T1 = typename T::first_type;
    // using T2 = typename T::second_type;

    // return std::make_tuple(
    //     piecewise_construct,
    //     uses_allocator_construction_args<T1>(a, arg.first),
    //     uses_allocator_construction_args<T2>(a, arg.second));
  // 每个成员各占一个参数元组，保留源对象供后续读取。
  return uses_allocator_construction_args<T>(a, std::piecewise_construct,
                                               std::forward_as_tuple(arg.first),
                                             std::forward_as_tuple(arg.second));
}

// Return a tuple of arguments appropriate for uses-allocator construction
// with allocator `Alloc` and ctor arguments `Args`.
// This overload handles specializations of `T` = `std::pair` for which
// `has_allocator<T, Alloc>` is true for either or both of the elements and
// a single argument of type rvalue-of-pair is passed in.
// 从右值二元组构造时保留成员的值类别，允许目标接管可移动资源。
template <class T, class Alloc, class U1, class U2>
auto uses_allocator_args_imp(std::true_type  /* is_pair */,
                             std::true_type  /* has_allocator */,
                             std::false_type /* prefix allocator arg */,
                             const Alloc& a,
                             std::pair<U1, U2>&& arg)
{
    // using T1 = typename T::first_type;
    // using T2 = typename T::second_type;

    // return std::make_tuple(
    //     piecewise_construct,
    //     uses_allocator_construction_args<T1>(a, forward<U1>(arg.first)),
    //     uses_allocator_construction_args<T2>(a, forward<U2>(arg.second)));
  // 按源成员声明类型分别转发，引用成员仍保持引用语义。
  return uses_allocator_construction_args<T>(a, std::piecewise_construct,
                                             std::forward_as_tuple(std::forward<U1>(arg.first)),
                                             std::forward_as_tuple(std::forward<U2>(arg.second)));
}

// Return a tuple of arguments appropriate for uses-allocator construction
// with allocator `Alloc` and ctor arguments `Args`.
// This overload handles specializations of `T` = `std::pair` for which
// `has_allocator<T, Alloc>` is true for either or both of the elements and
// two additional constructor arguments are passed in.
// 两个独立实参分别对应首成员和次成员。
template <class T, class Alloc, class U1, class U2>
auto uses_allocator_args_imp(std::true_type  /* is_pair */,
                             std::true_type  /* has_allocator */,
                             std::false_type /* prefix allocator arg */,
                             const Alloc& a,
                             U1&& arg1, U2&& arg2)
{
    // using T1 = typename T::first_type;
    // using T2 = typename T::second_type;

    // return std::make_tuple(
    //     piecewise_construct,
    //     uses_allocator_construction_args<T1>(a, forward<U1>(arg1)),
    //     uses_allocator_construction_args<T2>(a, forward<U2>(arg2)));
  // 各自包装成单参数元组，再走与分段构造相同的递归分派。
  return uses_allocator_construction_args<T>(
    a, std::piecewise_construct,
    std::forward_as_tuple(std::forward<U1>(arg1)),
    std::forward_as_tuple(std::forward<U2>(arg2)));
}

} // close namespace internal

// 根据目标是否为 pair、是否使用分配器及前置构造是否可行选择重载。
template <class T, class Alloc, class... Args>
auto uses_allocator_construction_args(const Alloc& a, Args&&... args)
{
    using namespace internal;
    // 三个类型标记只参与编译期选择，实际构造参数从分配器和后续实参取得。
    return uses_allocator_args_imp<T>(is_pair<T>(),
                                      has_allocator<T, Alloc>(),
                                      std::is_constructible<T, std::allocator_arg_t,
                                                            Alloc, Args...>(),
                                      a, std::forward<Args>(args)...);
}

// 在同一表达式内消费参数元组，按值返回构造完成的对象。
template <class T, class Alloc, class... Args>
T make_obj_using_allocator(const Alloc& a, Args&&... args)
{
  // 展开已插入分配器的参数，不要求调用方知道分配器位于哪一端。
  return make_from_tuple<T>(
    uses_allocator_construction_args<T>(a, std::forward<Args>(args)...));
}

// 调用方提供大小和对齐均满足要求的未初始化存储，并负责后续析构及回收。
template <class T, class Alloc, class... Args>
T* uninitialized_construct_using_allocator(T* p,
                                           const Alloc& a,
                                           Args&&... args)
{
  // 立即展开参数并把目标地址传给原位构造操作。
  return std::apply([p](auto&&... args2){
                      // 成功返回新对象地址，构造抛异常时向外传播，原存储仍归调用方。
                      return ::new(static_cast<void*>(p))
                        T(std::forward<decltype(args2)>(args2)...);
                    // 先按目标类型调整分配器位置，再把各参数转交构造函数。
                    }, uses_allocator_construction_args<T>(
		      a, std::forward<Args>(args)...));
}

} // namespace ceph
