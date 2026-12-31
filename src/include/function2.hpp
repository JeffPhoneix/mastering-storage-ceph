
//  Copyright 2015-2020 Denis Blank <denis.blank at outlook dot com>
//     Distributed under the Boost Software License, Version 1.0
//       (See accompanying file LICENSE_1_0.txt or copy at
//             http://www.boost.org/LICENSE_1_0.txt)

#ifndef FU2_INCLUDED_FUNCTION2_HPP_
#define FU2_INCLUDED_FUNCTION2_HPP_

#include <cassert>
#include <cstddef>
#include <cstdlib>
#include <memory>
#include <tuple>
#include <type_traits>
#include <utility>

// Defines:
// - FU2_HAS_DISABLED_EXCEPTIONS
// 先确定编译环境能否抛异常，空回调的失败路径依赖这个结果。
#if defined(FU2_WITH_DISABLED_EXCEPTIONS) ||                                   \
    defined(FU2_MACRO_DISABLE_EXCEPTIONS)
#define FU2_HAS_DISABLED_EXCEPTIONS
#else // FU2_WITH_DISABLED_EXCEPTIONS
#if defined(_MSC_VER)
#if !defined(_HAS_EXCEPTIONS) || (_HAS_EXCEPTIONS == 0)
#define FU2_HAS_DISABLED_EXCEPTIONS
#endif
#elif defined(__clang__)
#if !(__EXCEPTIONS && __has_feature(cxx_exceptions))
#define FU2_HAS_DISABLED_EXCEPTIONS
#endif
#elif defined(__GNUC__)
#if !__EXCEPTIONS
#define FU2_HAS_DISABLED_EXCEPTIONS
#endif
#endif
#endif // FU2_WITH_DISABLED_EXCEPTIONS
// - FU2_HAS_LIMITED_EMPTY_PROPAGATION
// 限制空值传播时，仅对后面列出的包装器和指针检查有效性。
#if defined(FU2_WITH_LIMITED_EMPTY_PROPAGATION)
#define FU2_HAS_LIMITED_EMPTY_PROPAGATION
#endif // FU2_WITH_NO_EMPTY_PROPAGATION
// - FU2_HAS_NO_FUNCTIONAL_HEADER
// 是否引入标准函数头决定空调用异常的来源及可识别的标准包装器。
#if !defined(FU2_WITH_NO_FUNCTIONAL_HEADER) &&                                 \
    !defined(FU2_NO_FUNCTIONAL_HEADER) &&                                      \
    (!defined(FU2_HAS_DISABLED_EXCEPTIONS) ||                                  \
     defined(FU2_HAS_LIMITED_EMPTY_PROPAGATION))
#include <functional>
#else
#define FU2_HAS_NO_FUNCTIONAL_HEADER
#endif
// - FU2_HAS_CXX17_NOEXCEPT_FUNCTION_TYPE
// 只有异常约束属于函数类型时才能单独生成不抛异常的签名特化。
#if defined(FU2_WITH_CXX17_NOEXCEPT_FUNCTION_TYPE)
#define FU2_HAS_CXX17_NOEXCEPT_FUNCTION_TYPE
#else // FU2_WITH_CXX17_NOEXCEPT_FUNCTION_TYPE
#if defined(_MSC_VER)
#if defined(_HAS_CXX17) && _HAS_CXX17
#define FU2_HAS_CXX17_NOEXCEPT_FUNCTION_TYPE
#endif
#elif defined(__cpp_noexcept_function_type)
#define FU2_HAS_CXX17_NOEXCEPT_FUNCTION_TYPE
#elif defined(__cplusplus) && (__cplusplus >= 201703L)
#define FU2_HAS_CXX17_NOEXCEPT_FUNCTION_TYPE
#endif
#endif // FU2_WITH_CXX17_NOEXCEPT_FUNCTION_TYPE

// - FU2_HAS_NO_EMPTY_PROPAGATION
// 完全禁用空值传播时，普通目标构造不再通过布尔转换识别空值。
#if defined(FU2_WITH_NO_EMPTY_PROPAGATION)
#define FU2_HAS_NO_EMPTY_PROPAGATION
#endif // FU2_WITH_NO_EMPTY_PROPAGATION

#if !defined(FU2_HAS_DISABLED_EXCEPTIONS)
#include <exception>
#endif

#if defined(__cpp_constexpr) && (__cpp_constexpr >= 201304)
#define FU2_DETAIL_CXX14_CONSTEXPR constexpr
#elif defined(__clang__) && defined(__has_feature)
#if __has_feature(__cxx_generic_lambdas__) &&                                  \
    __has_feature(__cxx_relaxed_constexpr__)
#define FU2_DETAIL_CXX14_CONSTEXPR constexpr
#endif
#elif defined(_MSC_VER) && (_MSC_VER >= 1915) && (_MSVC_LANG >= 201402)
#define FU2_DETAIL_CXX14_CONSTEXPR constexpr
#endif
#ifndef FU2_DETAIL_CXX14_CONSTEXPR
#define FU2_DETAIL_CXX14_CONSTEXPR
#endif

/// Hint for the compiler that this point should be unreachable
#if defined(_MSC_VER)
// NOLINTNEXTLINE(cppcoreguidelines-macro-usage)
#define FU2_DETAIL_UNREACHABLE_INTRINSIC() __assume(false)
#elif defined(__GNUC__)
// NOLINTNEXTLINE(cppcoreguidelines-macro-usage)
#define FU2_DETAIL_UNREACHABLE_INTRINSIC() __builtin_unreachable()
#elif defined(__has_builtin)
#if __has_builtin(__builtin_unreachable)
// NOLINTNEXTLINE(cppcoreguidelines-macro-usage)
#define FU2_DETAIL_UNREACHABLE_INTRINSIC() __builtin_unreachable()
#endif
#endif
#ifndef FU2_DETAIL_UNREACHABLE_INTRINSIC
// NOLINTNEXTLINE(cppcoreguidelines-macro-usage)
#define FU2_DETAIL_UNREACHABLE_INTRINSIC() abort()
#endif

/// Causes the application to exit abnormally
#if defined(_MSC_VER)
// NOLINTNEXTLINE(cppcoreguidelines-macro-usage)
#define FU2_DETAIL_TRAP() __debugbreak()
#elif defined(__GNUC__)
// NOLINTNEXTLINE(cppcoreguidelines-macro-usage)
#define FU2_DETAIL_TRAP() __builtin_trap()
#elif defined(__has_builtin)
#if __has_builtin(__builtin_trap)
// NOLINTNEXTLINE(cppcoreguidelines-macro-usage)
#define FU2_DETAIL_TRAP() __builtin_trap()
#endif
#endif
#ifndef FU2_DETAIL_TRAP
// NOLINTNEXTLINE(cppcoreguidelines-macro-usage)
#define FU2_DETAIL_TRAP() *(volatile int*)0x11 = 0
#endif

#ifndef NDEBUG
// NOLINTNEXTLINE(cppcoreguidelines-macro-usage)
#define FU2_DETAIL_UNREACHABLE() ::fu2::detail::unreachable_debug()
#else
// NOLINTNEXTLINE(cppcoreguidelines-macro-usage)
#define FU2_DETAIL_UNREACHABLE() FU2_DETAIL_UNREACHABLE_INTRINSIC()
#endif

namespace fu2 {
// 内联命名空间将此版本的包装器布局纳入类型名。
inline namespace abi_400 {
namespace detail {
// 将存储配置和签名属性分开传递，便于不同容量共用同一组调用规则。
template <typename Config, typename Property>
class function;

// 把参数包封装为单一类型，供后面的签名匹配逐项拆解。
template <typename...>
struct identity {};

// Equivalent to C++17's std::void_t which targets a bug in GCC,
// that prevents correct SFINAE behavior.
// See http://stackoverflow.com/questions/35753920 for details.
// 只有替换所有模板实参成功后才能取得空类型。
template <typename...>
struct deduce_to_void : std::common_type<void> {};

// 用于把表达式是否成立转化为偏特化选择条件。
template <typename... T>
using void_t = typename deduce_to_void<T...>::type;

// 探测目标自身的布尔转换时先去除引用和顶层限定。
template <typename T>
using unrefcv_t = std::remove_cv_t<std::remove_reference_t<T>>;

// 先判断表达式可调用，再决定是否检查其异常约束。
template <typename...>
struct lazy_and;

// 单个条件直接保留原特征的值。
template <typename B1>
struct lazy_and<B1> : B1 {};

// 首项为假时沿用首项，不实例化依赖调用合法性的第二项。
template <typename B1, typename B2>
struct lazy_and<B1, B2> : std::conditional<B1::value, B2, B1>::type {};

// template <typename B1, typename B2, typename B3, typename... Bn>
// struct lazy_and<B1, B2, B3, Bn...>
//     : std::conditional<B1::value, lazy_and<B2, B3, Bn...>, B1>::type {};

// Copy enabler helper class
// 允许复制时基类不额外限制派生包装器的特殊成员。
template <bool /*Copyable*/>
struct copyable {};
// 仅移动的拥有型包装器通过继承此特化禁用复制。
template <>
struct copyable<false> {
  copyable() = default;
  ~copyable() = default;
  // 禁止复制构造，保留移动构造以支持回调移交。
  copyable(copyable const&) = delete;
  copyable(copyable&&) = default;
  // 赋值同样只能转移，不能复制持有的状态。
  copyable& operator=(copyable const&) = delete;
  copyable& operator=(copyable&&) = default;
};

/// Configuration trait to configure the function_base class.
// 编译期配置决定目标的所有权、复制能力和内联存储布局。
template <bool Owning, bool Copyable, typename Capacity>
struct config {
  // Is true if the function is owning.
  // 拥有型包装器销毁所存的目标，若目标只是引用包装器，被引用对象仍由外部保活。
  static constexpr auto const is_owning = Owning;

  // Is true if the function is copyable.
  // 该开关决定拥有型目标能否复制，与允许调用多少次无关。
  static constexpr auto const is_copyable = Copyable;

  // The internal capacity of the function
  // used in small functor optimization.
  // The object shall expose the real capacity through Capacity::capacity
  // and the intended alignment through Capacity::alignment.
  // 容量策略同时给出预留字节数和对齐要求。
  using capacity = Capacity;
};

/// A config which isn't compatible to other configs
// 签名包决定可调用的重载集合，异常策略随签名一起传入分派表。
template <bool Throws, bool HasStrongExceptGuarantee, typename... Args>
struct property {
  // Is true when the function throws an exception on empty invocation.
  // 此标记控制空调用失败方式，不拦截有效目标自身抛出的异常。
  static constexpr auto const is_throwing = Throws;

  // Is true when the function throws an exception on empty invocation.
  // 移动和销毁路径据此声明异常约束，目标也要通过相应静态检查。
  static constexpr auto const is_strong_exception_guaranteed =
      HasStrongExceptGuarantee;
};

#ifndef NDEBUG
[[noreturn]] inline void unreachable_debug() {
  FU2_DETAIL_TRAP();
  std::abort();
}
#endif

/// Provides utilities for invocing callable objects
namespace invocation {
/// Invokes the given callable object with the given arguments
// 普通函数和函数对象按传入的值类别调用，返回类型和异常说明取自实际表达式。
template <typename Callable, typename... Args>
constexpr auto invoke(Callable&& callable, Args&&... args) noexcept(
    noexcept(std::forward<Callable>(callable)(std::forward<Args>(args)...)))
    -> decltype(std::forward<Callable>(callable)(std::forward<Args>(args)...)) {

  // 转发目标本身，保留仅允许右值调用的重载。
  return std::forward<Callable>(callable)(std::forward<Args>(args)...);
}
/// Invokes the given member function pointer by reference
// 首参为对象时用成员指针绑定接收者，其余参数交给成员函数。
template <typename T, typename Type, typename Self, typename... Args>
constexpr auto invoke(Type T::*member, Self&& self, Args&&... args) noexcept(
    noexcept((std::forward<Self>(self).*member)(std::forward<Args>(args)...)))
    -> decltype((std::forward<Self>(self).*
                 member)(std::forward<Args>(args)...)) {
  return (std::forward<Self>(self).*member)(std::forward<Args>(args)...);
}
/// Invokes the given member function pointer by pointer
// 首参为对象指针时改用指针成员访问表达式。
template <typename T, typename Type, typename Self, typename... Args>
constexpr auto invoke(Type T::*member, Self&& self, Args&&... args) noexcept(
    noexcept((std::forward<Self>(self)->*member)(std::forward<Args>(args)...)))
    -> decltype((std::forward<Self>(self)->*member)(
        std::forward<Args>(args)...)) {
  return (std::forward<Self>(self)->*member)(std::forward<Args>(args)...);
}
/// Invokes the given pointer to a scalar member by reference
// 读取对象上的数据成员时不再附加调用括号。
template <typename T, typename Type, typename Self>
constexpr auto
invoke(Type T::*member,
       Self&& self) noexcept(noexcept(std::forward<Self>(self).*member))
    -> decltype(std::forward<Self>(self).*member) {
  return (std::forward<Self>(self).*member);
}
/// Invokes the given pointer to a scalar member by pointer
// 指针接收者直接取成员，表达式决定返回类型。
template <typename T, typename Type, typename Self>
constexpr auto
invoke(Type T::*member,
       Self&& self) noexcept(noexcept(std::forward<Self>(self)->*member))
    -> decltype(std::forward<Self>(self)->*member) {
  return std::forward<Self>(self)->*member;
}

/// Deduces to a true type if the callable object can be invoked with
/// the given arguments.
/// We don't use invoke here because MSVC can't evaluate the nested expression
/// SFINAE here.
// 默认判为不可调用，只有对应表达式替换成功才选中特化。
template <typename T, typename Args, typename = void>
struct can_invoke : std::false_type {};
// 检查普通目标能否接收整个实参包，不在探测时执行目标。
template <typename T, typename... Args>
struct can_invoke<T, identity<Args...>,
                  decltype((void)std::declval<T>()(std::declval<Args>()...))>
    : std::true_type {};
// 检查左值接收者能否调用给定成员函数。
template <typename Pointer, typename T, typename... Args>
struct can_invoke<Pointer, identity<T&, Args...>,
                  decltype((void)((std::declval<T&>().*std::declval<Pointer>())(
                      std::declval<Args>()...)))> : std::true_type {};
// 右值接收者单独探测，以匹配带引用限定的成员函数。
template <typename Pointer, typename T, typename... Args>
struct can_invoke<Pointer, identity<T&&, Args...>,
                  decltype((
                      void)((std::declval<T&&>().*std::declval<Pointer>())(
                      std::declval<Args>()...)))> : std::true_type {};
// 指针接收者按解引用后的成员调用规则检查。
template <typename Pointer, typename T, typename... Args>
struct can_invoke<Pointer, identity<T*, Args...>,
                  decltype((
                      void)((std::declval<T*>()->*std::declval<Pointer>())(
                      std::declval<Args>()...)))> : std::true_type {};
// 只有一个左值对象时也允许读取数据成员。
template <typename Pointer, typename T>
struct can_invoke<Pointer, identity<T&>,
                  decltype((void)(std::declval<T&>().*std::declval<Pointer>()))>
    : std::true_type {};
// 对右值对象单独检查成员访问表达式。
template <typename Pointer, typename T>
struct can_invoke<Pointer, identity<T&&>,
                  decltype((void)(std::declval<T&&>().*
                                  std::declval<Pointer>()))> : std::true_type {
};
// 对象指针加成员指针也可构成一次无额外参数的读取。
template <typename Pointer, typename T>
struct can_invoke<Pointer, identity<T*>,
                  decltype((
                      void)(std::declval<T*>()->*std::declval<Pointer>()))>
    : std::true_type {};

// 普通签名不额外要求目标保证无异常。
template <bool RequiresNoexcept, typename T, typename Args>
struct is_noexcept_correct : std::true_type {};
// 需要无异常时按实际分派表达式检查目标及参数组合。
template <typename T, typename... Args>
struct is_noexcept_correct<true, T, identity<Args...>>
    : std::integral_constant<bool,
                             noexcept(::fu2::detail::invocation::invoke(
                                 std::declval<T>(), std::declval<Args>()...))> {
};
} // end namespace invocation

namespace overloading {
// 递归组合各函数对象，让编译器按实参类型选择重载。
template <typename... Args>
struct overload_impl;
// 当前目标和剩余目标分别存入基类，避免后一组调用运算符被遮蔽。
template <typename Current, typename Next, typename... Rest>
struct overload_impl<Current, Next, Rest...> : Current,
                                               overload_impl<Next, Rest...> {
  // 将首个对象移入当前基类，其余对象继续向下传递。
  explicit overload_impl(Current current, Next next, Rest... rest)
      : Current(std::move(current)),
        overload_impl<Next, Rest...>(std::move(next), std::move(rest)...) {
  }

  // 同时引入两侧重载，调用时无需按次序逐个尝试。
  using Current::operator();
  using overload_impl<Next, Rest...>::operator();
};
// 最后一个目标终止递归，只需暴露自己的调用运算符。
template <typename Current>
struct overload_impl<Current> : Current {
  // 保存最后一个对象及其捕获状态。
  explicit overload_impl(Current current) : Current(std::move(current)) {
  }

  using Current::operator();
};

// 对各目标按值存储，左值可能被复制，右值可转移捕获资源。
template <typename... T>
constexpr auto overload(T&&... callables) {
  return overload_impl<std::decay_t<T>...>{std::forward<T>(callables)...};
}
} // namespace overloading

/// Declares the namespace which provides the functionality to work with a
/// type-erased object.
namespace type_erasure {
/// Specialization to work with addresses of callable objects
// 视图只保存对象地址，调用者须保证被借用对象仍然存活。
template <typename T, typename = void>
struct address_taker {
  // 使用标准取址函数绕过目标可能重载的取址运算符。
  template <typename O>
  static auto take(O&& obj) {
    return std::addressof(obj);
  }
  // 可写视图恢复原对象引用，调用可更新其内部状态。
  static T& restore(void* ptr) {
    return *static_cast<T*>(ptr);
  }
  // 只读访问保留常量限定，避免误选可写重载。
  static T const& restore(void const* ptr) {
    return *static_cast<T const*>(ptr);
  }
  // 易变访问按原限定恢复引用。
  static T volatile& restore(void volatile* ptr) {
    return *static_cast<T volatile*>(ptr);
  }
  // 两种限定同时存在时一并传给目标。
  static T const volatile& restore(void const volatile* ptr) {
    return *static_cast<T const volatile*>(ptr);
  }
};
/// Specialization to work with addresses of raw function pointers
// 指针目标直接保存指针值，避免借用临时指针变量本身的地址。
template <typename T>
struct address_taker<T, std::enable_if_t<std::is_pointer<T>::value>> {
  // 擦除具体指针类型时不解引用目标。
  template <typename O>
  static void* take(O&& obj) {
    return reinterpret_cast<void*>(obj);
  }
  // 调用前按登记时的指针类型还原值，不把它解释为二级指针。
  template <typename O>
  static T restore(O ptr) {
    return reinterpret_cast<T>(const_cast<void*>(ptr));
  }
};

// 工厂集中管理堆上包装对象的分配与释放。
template <typename Box>
struct box_factory;
/// Store the allocator inside the box
// 让分配器随目标一起存放，释放时仍可取回原分配器状态。
template <bool IsCopyable, typename T, typename Allocator>
struct box : private Allocator {
  friend box_factory<box>;

  // 保存实际可调用对象及其捕获的资源。
  T value_;

  // 将分配器和目标分别移动到基类与成员。
  explicit box(T value, Allocator allocator_)
      : Allocator(std::move(allocator_)), value_(std::move(value)) {
  }

  // 默认特殊成员让复制或移动能力跟随分配器和目标。
  box(box&&) = default;
  box(box const&) = default;
  box& operator=(box&&) = default;
  box& operator=(box const&) = default;
  ~box() = default;
};
// 仅移动版本显式删除复制路径，即使目标本身可以复制。
template <typename T, typename Allocator>
struct box<false, T, Allocator> : private Allocator {
  friend box_factory<box>;

  // 独占保存目标，允许闭包携带不可复制的资源。
  T value_;

  // 构造后由同一个包装对象持有分配器和目标。
  explicit box(T value, Allocator allocator_)
      : Allocator(std::move(allocator_)), value_(std::move(value)) {
  }

  // 移交时允许移动构造与移动赋值，禁止两种复制操作。
  box(box&&) = default;
  box(box const&) = delete;
  box& operator=(box&&) = default;
  box& operator=(box const&) = delete;
  ~box() = default;
};

// 将目标分配器重绑定到包含分配器状态的完整包装类型。
template <bool IsCopyable, typename T, typename Allocator>
struct box_factory<box<IsCopyable, T, Allocator>> {
  // 实际申请的一个元素须容纳整个包装对象。
  using real_allocator =
      typename std::allocator_traits<std::decay_t<Allocator>>::
          template rebind_alloc<box<IsCopyable, T, Allocator>>;

  /// Allocates space through the boxed allocator
  // 从现有包装对象取得分配器，为新对象申请尚未构造的空间。
  static box<IsCopyable, T, Allocator>*
  box_allocate(box<IsCopyable, T, Allocator> const* me) {
    // 保留有状态分配器的来源，不能假定默认实例可互换。
    real_allocator allocator_(*static_cast<Allocator const*>(me));

    // 仅分配一个包装对象的空间，构造由调用方负责。
    return static_cast<box<IsCopyable, T, Allocator>*>(
        std::allocator_traits<real_allocator>::allocate(allocator_, 1U));
  }

  /// Destroys the box through the given allocator
  // 堆上对象须先析构，再通过配套分配器归还内存。
  static void box_deallocate(box<IsCopyable, T, Allocator>* me) {
    // 在析构前复制分配器状态，否则其基类子对象也会失效。
    real_allocator allocator_(*static_cast<Allocator const*>(me));

    // 先销毁目标及捕获值，再释放承载它们的存储。
    me->~box();
    std::allocator_traits<real_allocator>::deallocate(allocator_, me, 1U);
  }
};

/// Creates a box containing the given value and allocator
// 将传入引用衰变成按值保存的目标和分配器，复制策略由配置决定。
template <bool IsCopyable, typename T, typename Allocator>
auto make_box(std::integral_constant<bool, IsCopyable>, T&& value,
              Allocator&& allocator_) {
  return box<IsCopyable, std::decay_t<T>, std::decay_t<Allocator>>(
      std::forward<T>(value), std::forward<Allocator>(allocator_));
}

// 普通类型不能直接交给拥有型命令表。
template <typename T>
struct is_box : std::false_type {};
// 仅匹配包含目标与分配器的内部包装类型。
template <bool IsCopyable, typename T, typename Allocator>
struct is_box<box<IsCopyable, T, Allocator>> : std::true_type {};

/// Provides access to the pointer to a heal allocated erased object
/// as well to the inplace storage.
// 同一地址既可容纳外部指针，也可作为内联对象存储的起点。
union data_accessor {
  // 默认构造不指定当前表示，使用前由选中的路径写入。
  data_accessor() = default;
  // 空视图通过空指针记录没有借用目标。
  explicit constexpr data_accessor(std::nullptr_t) noexcept : ptr_(nullptr) {
  }
  // 指针形式直接存入已擦除类型的地址。
  explicit constexpr data_accessor(void* ptr) noexcept : ptr_(ptr) {
  }
  // 统一保存地址，调用入口按签名恢复所需限定。
  explicit constexpr data_accessor(void const* ptr) noexcept
      : data_accessor(const_cast<void*>(ptr)) {
  }

  // 重新绑定视图只替换借用地址。
  constexpr void assign_ptr(void* ptr) noexcept {
    ptr_ = ptr;
  }
  // 常量地址共用同一个指针槽，保存时移除顶层访问限制。
  constexpr void assign_ptr(void const* ptr) noexcept {
    ptr_ = const_cast<void*>(ptr);
  }

  /// The pointer we use if the object is on the heap
  // 堆对象和借用视图使用此槽，释放责任由外层策略决定。
  void* ptr_;
  /// The first field of the inplace storage
  // 内联定位从此处起算，查询空状态时临时存放布尔结果。
  std::size_t inplace_storage_;
};

/// See opcode::op_fetch_empty
// 命令接口没有返回值，借助输出存储传回是否为空。
static FU2_DETAIL_CXX14_CONSTEXPR void write_empty(data_accessor* accessor,
                                                   bool empty) noexcept {
  accessor->inplace_storage_ = std::size_t(empty);
}

// 将源访问器所指对象的常量限定传给恢复后的类型。
template <typename From, typename To>
using transfer_const_t =
    std::conditional_t<std::is_const<std::remove_pointer_t<From>>::value,
                       std::add_const_t<To>, To>;
// 易变限定独立传递，可与常量限定组合。
template <typename From, typename To>
using transfer_volatile_t =
    std::conditional_t<std::is_volatile<std::remove_pointer_t<From>>::value,
                       std::add_volatile_t<To>, To>;

/// The retriever when the object is allocated inplace
// 内联目标每次按相同大小和对齐规则重新定位。
template <typename T, typename Accessor>
FU2_DETAIL_CXX14_CONSTEXPR auto retrieve(std::true_type /*is_inplace*/,
                                         Accessor from,
                                         std::size_t from_capacity) {
  // 恢复结果保留访问器指向类型的两种限定。
  using type = transfer_const_t<Accessor, transfer_volatile_t<Accessor, void>>*;

  /// Process the command by using the data inside the internal capacity
  // 用局部地址副本计算对齐位置，不改写原有存储起点。
  auto storage = &(from->inplace_storage_);
  auto inplace = const_cast<void*>(static_cast<type>(storage));
  // 对齐填充和对象大小合计超出容量时返回空指针，构造端据此转向堆。
  return type(std::align(alignof(T), sizeof(T), inplace, from_capacity));
}

/// The retriever which is used when the object is allocated
/// through the allocator
// 外部分配的对象直接取指针，内联区容量不再参与计算。
template <typename T, typename Accessor>
constexpr auto retrieve(std::false_type /*is_inplace*/, Accessor from,
                        std::size_t /*from_capacity*/) {

  return from->ptr_;
}

namespace invocation_table {
// 允许抛异常时优先复用标准异常，未引入标准函数头才提供本地实现。
#if !defined(FU2_HAS_DISABLED_EXCEPTIONS)
#if defined(FU2_HAS_NO_FUNCTIONAL_HEADER)
struct bad_function_call : std::exception {
  bad_function_call() noexcept {
  }

  char const* what() const noexcept override {
    return "bad function call";
  }
};
#else
using std::bad_function_call;
#endif
#endif

// 为支持的签名组合生成调用入口，区分常量、易变、引用及异常限定。
#ifdef FU2_HAS_CXX17_NOEXCEPT_FUNCTION_TYPE
#define FU2_DETAIL_EXPAND_QUALIFIERS_NOEXCEPT(F)                               \
  F(, , noexcept, , &)                                                         \
  F(const, , noexcept, , &)                                                    \
  F(, volatile, noexcept, , &)                                                 \
  F(const, volatile, noexcept, , &)                                            \
  F(, , noexcept, &, &)                                                        \
  F(const, , noexcept, &, &)                                                   \
  F(, volatile, noexcept, &, &)                                                \
  F(const, volatile, noexcept, &, &)                                           \
  F(, , noexcept, &&, &&)                                                      \
  F(const, , noexcept, &&, &&)                                                 \
  F(, volatile, noexcept, &&, &&)                                              \
  F(const, volatile, noexcept, &&, &&)
#define FU2_DETAIL_EXPAND_CV_NOEXCEPT(F)                                       \
  F(, , noexcept)                                                              \
  F(const, , noexcept)                                                         \
  F(, volatile, noexcept)                                                      \
  F(const, volatile, noexcept)
#else // FU2_HAS_CXX17_NOEXCEPT_FUNCTION_TYPE
#define FU2_DETAIL_EXPAND_QUALIFIERS_NOEXCEPT(F)
#define FU2_DETAIL_EXPAND_CV_NOEXCEPT(F)
#endif // FU2_HAS_CXX17_NOEXCEPT_FUNCTION_TYPE

// 拥有型入口仅在签名带 && 时将目标转为右值，调用本身不会清空包装器。
#define FU2_DETAIL_EXPAND_QUALIFIERS(F)                                        \
  F(, , , , &)                                                                 \
  F(const, , , , &)                                                            \
  F(, volatile, , , &)                                                         \
  F(const, volatile, , , &)                                                    \
  F(, , , &, &)                                                                \
  F(const, , , &, &)                                                           \
  F(, volatile, , &, &)                                                        \
  F(const, volatile, , &, &)                                                   \
  F(, , , &&, &&)                                                              \
  F(const, , , &&, &&)                                                         \
  F(, volatile, , &&, &&)                                                      \
  F(const, volatile, , &&, &&)                                                 \
  FU2_DETAIL_EXPAND_QUALIFIERS_NOEXCEPT(F)
// 仅需区分函数指针自身限定时省略引用维度。
#define FU2_DETAIL_EXPAND_CV(F)                                                \
  F(, , )                                                                      \
  F(const, , )                                                                 \
  F(, volatile, )                                                              \
  F(const, volatile, )                                                         \
  FU2_DETAIL_EXPAND_CV_NOEXCEPT(F)

/// If the function is qualified as noexcept, the call will never throw
// 无异常签名不能向外抛出空调用异常，无论策略如何都终止进程。
template <bool IsNoexcept>
[[noreturn]] void throw_or_abortnoexcept(
    std::integral_constant<bool, IsNoexcept> /*is_throwing*/) noexcept {
  std::abort();
}
/// Calls std::abort on empty function calls
// 普通签名若禁用空调用抛错，同样直接终止。
[[noreturn]] inline void
throw_or_abort(std::false_type /*is_throwing*/) noexcept {
  std::abort();
}
/// Throws bad_function_call on empty funciton calls
// 允许抛错时报告空函数调用，编译环境禁用异常则退回终止路径。
[[noreturn]] inline void throw_or_abort(std::true_type /*is_throwing*/) {
#ifdef FU2_HAS_DISABLED_EXCEPTIONS
  throw_or_abort(std::false_type{});
#else
  throw bad_function_call{};
#endif
}

// 按完整签名生成擦除后的入口及其参数检查规则。
template <typename T>
struct function_trait;

// 用宏拼接结果把有无异常限定映射到布尔特征。
using is_noexcept_ = std::false_type;
using is_noexcept_noexcept = std::true_type;

// 拥有型入口按存储方式取出包装对象，视图入口从借用地址恢复目标。
// 空入口不访问存储，直接按签名异常约束和抛错策略处理失败。
#define FU2_DEFINE_FUNCTION_TRAIT(CONST, VOLATILE, NOEXCEPT, OVL_REF, REF)     \
  template <typename Ret, typename... Args>                                    \
  struct function_trait<Ret(Args...) CONST VOLATILE OVL_REF NOEXCEPT> {        \
    using pointer_type = Ret (*)(data_accessor CONST VOLATILE*,                \
                                 std::size_t capacity, Args...);               \
    template <typename T, bool IsInplace>                                      \
    struct internal_invoker {                                                  \
      static Ret invoke(data_accessor CONST VOLATILE* data,                    \
                        std::size_t capacity, Args... args) NOEXCEPT {         \
        auto obj = retrieve<T>(std::integral_constant<bool, IsInplace>{},      \
                               data, capacity);                                \
        auto box = static_cast<T CONST VOLATILE*>(obj);                        \
        return invocation::invoke(                                             \
            static_cast<std::decay_t<decltype(box->value_)> CONST VOLATILE     \
                            REF>(box->value_),                                 \
            std::forward<Args>(args)...);                                      \
      }                                                                        \
    };                                                                         \
                                                                               \
    template <typename T>                                                      \
    struct view_invoker {                                                      \
      static Ret invoke(data_accessor CONST VOLATILE* data, std::size_t,       \
                        Args... args) NOEXCEPT {                               \
                                                                               \
        auto ptr = static_cast<void CONST VOLATILE*>(data->ptr_);              \
        return invocation::invoke(address_taker<T>::restore(ptr),              \
                                  std::forward<Args>(args)...);                \
      }                                                                        \
    };                                                                         \
                                                                               \
    template <typename T>                                                      \
    using callable = T CONST VOLATILE REF;                                     \
                                                                               \
    using arguments = identity<Args...>;                                       \
                                                                               \
    using is_noexcept = is_noexcept_##NOEXCEPT;                                \
                                                                               \
    template <bool Throws>                                                     \
    struct empty_invoker {                                                     \
      static Ret invoke(data_accessor CONST VOLATILE* /*data*/,                \
                        std::size_t /*capacity*/, Args... /*args*/) NOEXCEPT { \
        throw_or_abort##NOEXCEPT(std::integral_constant<bool, Throws>{});      \
      }                                                                        \
    };                                                                         \
  };

// 视图入口直接使用 restore 的结果，普通对象仍按左值引用传入，函数指针按值传入。
FU2_DETAIL_EXPAND_QUALIFIERS(FU2_DEFINE_FUNCTION_TRAIT)
#undef FU2_DEFINE_FUNCTION_TRAIT

/// Deduces to the function pointer to the given signature
// 擦除目标类型后仍保留返回值和各实参类型。
template <typename Signature>
using function_pointer_of = typename function_trait<Signature>::pointer_type;

// 签名数量决定直接保存一个入口还是保存共享表地址。
template <typename... Args>
struct invoke_table;

/// We optimize the vtable_t in case there is a single function overload
// 单签名无需额外的元组查找。
template <typename First>
struct invoke_table<First> {
  // 直接存储该签名对应的函数指针。
  using type = function_pointer_of<First>;

  /// Return the function pointer itself
  // 统一接受索引参数，但单入口只能取第零项。
  template <std::size_t Index>
  static constexpr auto fetch(type pointer) noexcept {
    static_assert(Index == 0U, "The index should be 0 here!");
    return pointer;
  }

  /// Returns the thunk of an single overloaded callable
  // 为具体包装类型和内联标记选定拥有型调用入口。
  template <typename T, bool IsInplace>
  static constexpr type get_invocation_table_of() noexcept {
    return &function_trait<First>::template internal_invoker<T,
                                                             IsInplace>::invoke;
  }
  /// Returns the thunk of an single overloaded callable
  // 视图只需知道被借用类型，无需知道内部容量。
  template <typename T>
  static constexpr type get_invocation_view_table_of() noexcept {
    return &function_trait<First>::template view_invoker<T>::invoke;
  }
  /// Returns the thunk of an empty single overloaded callable
  // 空包装器也有合法入口，调用时由该入口处理失败。
  template <bool IsThrowing>
  static constexpr type get_empty_invocation_table() noexcept {
    return &function_trait<First>::template empty_invoker<IsThrowing>::invoke;
  }
};
/// We generate a table in case of multiple function overloads
// 多签名表按声明顺序存放不同类型的函数指针。
template <typename First, typename Second, typename... Args>
struct invoke_table<First, Second, Args...> {
  // 实例只保存只读元组地址，无需逐个复制各重载的指针。
  using type =
      std::tuple<function_pointer_of<First>, function_pointer_of<Second>,
                 function_pointer_of<Args>...> const*;

  /// Return the function pointer at the particular index
  // 编译期下标来自选中的调用运算符，直接定位对应入口。
  template <std::size_t Index>
  static constexpr auto fetch(type table) noexcept {
    return std::get<Index>(*table);
  }

  /// The invocation vtable for a present object
  // 同一目标的各个签名共享一种存储方式。
  template <typename T, bool IsInplace>
  struct invocation_vtable : public std::tuple<function_pointer_of<First>,
                                               function_pointer_of<Second>,
                                               function_pointer_of<Args>...> {
    // 按签名包顺序生成入口，确保下标与外层重载一致。
    constexpr invocation_vtable() noexcept
        : std::tuple<function_pointer_of<First>, function_pointer_of<Second>,
                     function_pointer_of<Args>...>(std::make_tuple(
              &function_trait<First>::template internal_invoker<
                  T, IsInplace>::invoke,
              &function_trait<Second>::template internal_invoker<
                  T, IsInplace>::invoke,
              &function_trait<Args>::template internal_invoker<
                  T, IsInplace>::invoke...)) {
    }
  };

  /// Returns the thunk of an multi overloaded callable
  // 同一包装类型和存储方式复用静态常量表。
  template <typename T, bool IsInplace>
  static type get_invocation_table_of() noexcept {
    static invocation_vtable<T, IsInplace> const table;
    return &table;
  }

  /// The invocation vtable for a present object
  // 视图表的各个入口都从外部地址恢复目标。
  template <typename T>
  struct invocation_view_vtable
      : public std::tuple<function_pointer_of<First>,
                          function_pointer_of<Second>,
                          function_pointer_of<Args>...> {
    // 构造元组时只绑定目标类型，不保存任何实例地址。
    constexpr invocation_view_vtable() noexcept
        : std::tuple<function_pointer_of<First>, function_pointer_of<Second>,
                     function_pointer_of<Args>...>(std::make_tuple(
              &function_trait<First>::template view_invoker<T>::invoke,
              &function_trait<Second>::template view_invoker<T>::invoke,
              &function_trait<Args>::template view_invoker<T>::invoke...)) {
    }
  };

  /// Returns the thunk of an multi overloaded callable
  // 不同视图可共享同一类型的调用表，各自保存借用地址。
  template <typename T>
  static type get_invocation_view_table_of() noexcept {
    static invocation_view_vtable<T> const table;
    return &table;
  }

  /// The invocation table for an empty wrapper
  // 空表为每个签名提供失败入口，无需构造占位目标。
  template <bool IsThrowing>
  struct empty_vtable : public std::tuple<function_pointer_of<First>,
                                          function_pointer_of<Second>,
                                          function_pointer_of<Args>...> {
    // 每个位置保留原签名的返回类型和异常约束。
    constexpr empty_vtable() noexcept
        : std::tuple<function_pointer_of<First>, function_pointer_of<Second>,
                     function_pointer_of<Args>...>(
              std::make_tuple(&function_trait<First>::template empty_invoker<
                                  IsThrowing>::invoke,
                              &function_trait<Second>::template empty_invoker<
                                  IsThrowing>::invoke,
                              &function_trait<Args>::template empty_invoker<
                                  IsThrowing>::invoke...)) {
    }
  };

  /// Returns the thunk of an multi single overloaded callable
  // 按空调用策略共享失败入口表。
  template <bool IsThrowing>
  static type get_empty_invocation_table() noexcept {
    static empty_vtable<IsThrowing> const table;
    return &table;
  }
};

// 从零开始为各签名建立重载，索引对应同序调用表。
template <std::size_t Index, typename Function, typename... Signatures>
class operator_impl;

// 递归层引入余下重载并递增索引，最后一层按所有权和复制配置选择基类。
// 每层都将外层包装器还原为带相应限定的访问路径，再按索引转发参数。
#define FU2_DEFINE_FUNCTION_TRAIT(CONST, VOLATILE, NOEXCEPT, OVL_REF, REF)     \
  template <std::size_t Index, typename Function, typename Ret,                \
            typename... Args, typename Next, typename... Signatures>           \
  class operator_impl<Index, Function,                                         \
                      Ret(Args...) CONST VOLATILE OVL_REF NOEXCEPT, Next,      \
                      Signatures...>                                           \
      : operator_impl<Index + 1, Function, Next, Signatures...> {              \
                                                                               \
    template <std::size_t, typename, typename...>                              \
    friend class operator_impl;                                                \
                                                                               \
  protected:                                                                   \
    operator_impl() = default;                                                 \
    ~operator_impl() = default;                                                \
    operator_impl(operator_impl const&) = default;                             \
    operator_impl(operator_impl&&) = default;                                  \
    operator_impl& operator=(operator_impl const&) = default;                  \
    operator_impl& operator=(operator_impl&&) = default;                       \
                                                                               \
    using operator_impl<Index + 1, Function, Next, Signatures...>::operator(); \
                                                                               \
    Ret operator()(Args... args) CONST VOLATILE OVL_REF NOEXCEPT {             \
      auto parent = static_cast<Function CONST VOLATILE*>(this);               \
      using erasure_t = std::decay_t<decltype(parent->erasure_)>;              \
                                                                               \
      /* `std::decay_t<decltype(parent->erasure_)>` is a workaround for a   */ \
      /* compiler regression of MSVC 16.3.1, see #29 for details.           */ \
      return std::decay_t<decltype(parent->erasure_)>::template invoke<Index>( \
          static_cast<erasure_t CONST VOLATILE REF>(parent->erasure_),         \
          std::forward<Args>(args)...);                                        \
    }                                                                          \
  };                                                                           \
  template <std::size_t Index, typename Config, typename Property,             \
            typename Ret, typename... Args>                                    \
  class operator_impl<Index, function<Config, Property>,                       \
                      Ret(Args...) CONST VOLATILE OVL_REF NOEXCEPT>            \
      : copyable<!Config::is_owning || Config::is_copyable> {                  \
                                                                               \
    template <std::size_t, typename, typename...>                              \
    friend class operator_impl;                                                \
                                                                               \
  protected:                                                                   \
    operator_impl() = default;                                                 \
    ~operator_impl() = default;                                                \
    operator_impl(operator_impl const&) = default;                             \
    operator_impl(operator_impl&&) = default;                                  \
    operator_impl& operator=(operator_impl const&) = default;                  \
    operator_impl& operator=(operator_impl&&) = default;                       \
                                                                               \
    Ret operator()(Args... args) CONST VOLATILE OVL_REF NOEXCEPT {             \
      auto parent =                                                            \
          static_cast<function<Config, Property> CONST VOLATILE*>(this);       \
      using erasure_t = std::decay_t<decltype(parent->erasure_)>;              \
                                                                               \
      /* `std::decay_t<decltype(parent->erasure_)>` is a workaround for a   */ \
      /* compiler regression of MSVC 16.3.1, see #29 for details.           */ \
      return std::decay_t<decltype(parent->erasure_)>::template invoke<Index>( \
          static_cast<erasure_t CONST VOLATILE REF>(parent->erasure_),         \
          std::forward<Args>(args)...);                                        \
    }                                                                          \
  };

// 一次展开覆盖各类限定，避免把只允许右值的调用误派给左值。
FU2_DETAIL_EXPAND_QUALIFIERS(FU2_DEFINE_FUNCTION_TRAIT)
#undef FU2_DEFINE_FUNCTION_TRAIT
} // namespace invocation_table

namespace tables {
/// Identifies the action which is dispatched on the erased object
// 类型擦除后通过命令操作目标寿命，实际调用另走签名表。
enum class opcode {
  // 移交目标后由外层重置源表。
  op_move,         ///< Move the object and set the vtable
  // 在目标位置构造独立副本，保留源对象。
  op_copy,         ///< Copy the object and set the vtable
  // 销毁后仍要继续使用包装器时切换到空表。
  op_destroy,      ///< Destroy the object and reset the vtable
  // 析构或即将覆盖表时只释放目标。
  op_weak_destroy, ///< Destroy the object without resetting the vtable
  // 通过输出槽传回状态，不读取可能已失效的目标字节。
  op_fetch_empty,  ///< Stores true or false into the to storage
                   ///< to indicate emptiness
};

/// Abstraction for a vtable together with a command table
/// TODO Add optimization for a single formal argument
/// TODO Add optimization to merge both tables if the function is size
/// optimized
// 表的类型仅依赖调用属性，允许不同容量的包装器互相移交。
template <typename Property>
class vtable;
// 每个实例同时保存寿命管理入口和按签名调用的入口。
template <bool IsThrowing, bool HasStrongExceptGuarantee,
          typename... FormalArgs>
class vtable<property<IsThrowing, HasStrongExceptGuarantee, FormalArgs...>> {
  // 源与目标各带独立的字节容量，跨配置转移时可能不同。
  using command_function_t = void (*)(vtable* /*this*/, opcode /*op*/,
                                      data_accessor* /*from*/,
                                      std::size_t /*from_capacity*/,
                                      data_accessor* /*to*/,
                                      std::size_t /*to_capacity*/);

  // 用完整签名包确定调用表布局。
  using invoke_table_t = invocation_table::invoke_table<FormalArgs...>;

  // 命令指针同时编码当前目标类型和实际存储方式。
  command_function_t cmd_;
  // 单签名保存函数指针，多签名保存静态表地址。
  typename invoke_table_t::type vtable_;

  // 具体类型只在生成命令处理函数时可见。
  template <typename T>
  struct trait {
    // 要求目标已经封装，否则堆释放时无法取回分配器。
    static_assert(is_box<T>::value,
                  "The trait must be specialized with a box!");

    /// The command table
    // 存储方式由源表决定，目的端可能需要重新选择。
    template <bool IsInplace>
    static void process_cmd(vtable* to_table, opcode op, data_accessor* from,
                            std::size_t from_capacity, data_accessor* to,
                            std::size_t to_capacity) {

      switch (op) {
        // 移动前按源容量和对齐要求恢复原对象。
        case opcode::op_move: {
          /// Retrieve the pointer to the object
          auto box = static_cast<T*>(retrieve<T>(
              std::integral_constant<bool, IsInplace>{}, from, from_capacity));
          assert(box && "The object must not be over aligned or null!");

          // 堆对象已有独立地址，直接转交指针，无需移动其中的闭包。
          if (!IsInplace) {
            // Just swap both pointers if we allocated on the heap
            to->ptr_ = from->ptr_;

#ifndef NDEBUG
            // We don't need to null the pointer since we know that
            // we don't own the data anymore through the vtable
            // which is set to empty.
            from->ptr_ = nullptr;
#endif

            // 目标仍采用堆表示，即使新包装器有更大的内联空间。
            to_table->template set_allocated<T>();

          }
          // The object is allocated inplace
          else {
            // 内联地址随源对象失效，必须在目标存储中重新构造。
            construct(std::true_type{}, std::move(*box), to_table, to,
                      to_capacity);
            // 目标构造完成后结束源内联对象的寿命。
            box->~T();
          }
          return;
        }
        // 复制时只读源对象，目的端单独选择内联或堆存储。
        case opcode::op_copy: {
          auto box = static_cast<T const*>(retrieve<T>(
              std::integral_constant<bool, IsInplace>{}, from, from_capacity));
          assert(box && "The object must not be over aligned or null!");

          // 仅可复制的包装对象允许进入此命令。
          assert(std::is_copy_constructible<T>::value &&
                 "The box is required to be copyable here!");

          // Try to allocate the object inplace
          // 用类型特征选择构造重载，避免为仅移动目标实例化非法复制。
          construct(std::is_copy_constructible<T>{}, *box, to_table, to,
                    to_capacity);
          return;
        }
        // 两种销毁命令共享资源释放步骤，区别在于是否重置表。
        case opcode::op_destroy:
        case opcode::op_weak_destroy: {

          // 销毁只需要源位置，不接收目的缓冲区。
          assert(!to && !to_capacity && "Arg overflow!");
          auto box = static_cast<T*>(retrieve<T>(
              std::integral_constant<bool, IsInplace>{}, from, from_capacity));

          // 内联对象只需析构，空间随外层包装器一同回收。
          if (IsInplace) {
            box->~T();
          } else {
            // 堆对象还须通过保存的分配器归还存储。
            box_factory<T>::box_deallocate(box);
          }

          // 显式清空后下一次调用必须命中空入口。
          if (op == opcode::op_destroy) {
            to_table->set_empty();
          }
          return;
        }
        // 进入具体类型的命令表就表示当前存在目标。
        case opcode::op_fetch_empty: {
          write_empty(to, false);
          return;
        }
      }

      // 枚举中的有效命令均应已返回。
      FU2_DETAIL_UNREACHABLE();
    }

    // 在目标位置构造包装对象，按目的端实际可用空间选择布局。
    template <typename Box>
    static void
    construct(std::true_type /*apply*/, Box&& box, vtable* to_table,
              data_accessor* to,
              std::size_t to_capacity) noexcept(HasStrongExceptGuarantee) {
      // Try to allocate the object inplace
      // 先试对齐后的内联区，无法同时满足大小和对齐时得到空地址。
      void* storage = retrieve<T>(std::true_type{}, to, to_capacity);
      // 找到位置就安装按内联偏移恢复对象的入口。
      if (storage) {
        to_table->template set_inplace<T>();
      } else {
        // Allocate the object through the allocator
        // 空间不足才分配一个完整包装对象，并记住外部地址。
        to->ptr_ = storage =
            box_factory<std::decay_t<Box>>::box_allocate(std::addressof(box));
        // 后续调用和析构都要按堆对象解释该地址。
        to_table->template set_allocated<T>();
      }
      // 表和存储已选定后才执行构造，此处没有捕获构造异常或回滚堆分配。
      new (storage) T(std::forward<Box>(box));
    }

    // 不可复制类型用空实现避免编译复制表达式，合法调用由上层配置限制。
    template <typename Box>
    static void
    construct(std::false_type /*apply*/, Box&& /*box*/, vtable* /*to_table*/,
              data_accessor* /*to*/,
              std::size_t /*to_capacity*/) noexcept(HasStrongExceptGuarantee) {
    }
  };

  /// The command table
  // 空表没有需要访问的源对象，所有命令都只处理状态。
  static void empty_cmd(vtable* to_table, opcode op, data_accessor* /*from*/,
                        std::size_t /*from_capacity*/, data_accessor* to,
                        std::size_t /*to_capacity*/) {

    switch (op) {
      // 移动或复制空值时直接让目的端也进入空状态。
      case opcode::op_move:
      case opcode::op_copy: {
        to_table->set_empty();
        break;
      }
      // 空对象没有待销毁的目标，两种销毁都无需操作。
      case opcode::op_destroy:
      case opcode::op_weak_destroy: {
        // Do nothing
        break;
      }
      // 将空状态写到查询方提供的临时槽。
      case opcode::op_fetch_empty: {
        write_empty(to, true);
        break;
      }
      // 未知命令不属于表的有效调用约定。
      default: {
        FU2_DETAIL_UNREACHABLE();
      }
    }
  }

public:
  // 默认构造仅预留表字段，使用前由外层设空或初始化。
  vtable() noexcept = default;

  /// Initialize an object at the given position
  // 首次保存目标时以完整包装类型实例化对应管理入口。
  template <typename T>
  static void init(vtable& table, T&& object, data_accessor* to,
                   std::size_t to_capacity) {

    trait<std::decay_t<T>>::construct(std::true_type{}, std::forward<T>(object),
                                      &table, to, to_capacity);
  }

  /// Moves the object at the given position
  // 由源表向目标表移交所有权，分别传入两端实际容量。
  void move(vtable& to_table, data_accessor* from, std::size_t from_capacity,
            data_accessor* to,
            std::size_t to_capacity) noexcept(HasStrongExceptGuarantee) {
    // 先完成指针移交或内联重建。
    cmd_(&to_table, opcode::op_move, from, from_capacity, to, to_capacity);
    // 再把源表切为空状态，源析构就不会二次释放。
    set_empty();
  }

  /// Destroys the object at the given position
  // 复制命令共用可写指针接口，具体处理仍以常量方式读取源对象。
  void copy(vtable& to_table, data_accessor const* from,
            std::size_t from_capacity, data_accessor* to,
            std::size_t to_capacity) const {
    cmd_(&to_table, opcode::op_copy, const_cast<data_accessor*>(from),
         from_capacity, to, to_capacity);
  }

  /// Destroys the object at the given position
  // 主动清空需要同时释放资源和重设调用入口。
  void destroy(data_accessor* from,
               std::size_t from_capacity) noexcept(HasStrongExceptGuarantee) {
    cmd_(this, opcode::op_destroy, from, from_capacity, nullptr, 0U);
  }

  /// Destroys the object at the given position without invalidating the
  /// vtable
  // 外层即将析构或重新赋值时省去写空表的步骤。
  void
  weak_destroy(data_accessor* from,
               std::size_t from_capacity) noexcept(HasStrongExceptGuarantee) {
    cmd_(this, opcode::op_weak_destroy, from, from_capacity, nullptr, 0U);
  }

  /// Returns true when the vtable doesn't hold any erased object
  // 用命令判断是否为空，内联字节不能当作空指针比较。
  bool empty() const noexcept {
    data_accessor data;
    // 查询不需要源数据，只有临时输出槽会被写入。
    cmd_(nullptr, opcode::op_fetch_empty, nullptr, 0U, &data, 0U);
    return bool(data.inplace_storage_);
  }

  /// Invoke the function at the given index
  // 按选中的签名索引提取入口，再同步转发所有参数。
  template <std::size_t Index, typename... Args>
  constexpr decltype(auto) invoke(Args&&... args) const {
    auto thunk = invoke_table_t::template fetch<Index>(vtable_);
    return thunk(std::forward<Args>(args)...);
  }
  /// Invoke the function at the given index
  // 易变限定的包装器也从同一组签名中选择对应入口。
  template <std::size_t Index, typename... Args>
  constexpr decltype(auto) invoke(Args&&... args) const volatile {
    auto thunk = invoke_table_t::template fetch<Index>(vtable_);
    return thunk(std::forward<Args>(args)...);
  }

  // 安装内联表示的调用与管理函数，两者须对定位方式达成一致。
  template <typename T>
  void set_inplace() noexcept {
    using type = std::decay_t<T>;
    // 调用端按容量重算对齐后的对象位置。
    vtable_ = invoke_table_t::template get_invocation_table_of<type, true>();
    // 管理端按内联规则移动和析构。
    cmd_ = &trait<type>::template process_cmd<true>;
  }

  // 外部分配成功后切换到间接寻址的两套入口。
  template <typename T>
  void set_allocated() noexcept {
    using type = std::decay_t<T>;
    // 调用端直接读取保存的堆地址。
    vtable_ = invoke_table_t::template get_invocation_table_of<type, false>();
    // 管理端负责移交指针或通过分配器释放。
    cmd_ = &trait<type>::template process_cmd<false>;
  }

  // 清空时同时替换调用入口与管理命令，旧存储内容不再决定状态。
  void set_empty() noexcept {
    vtable_ = invoke_table_t::template get_empty_invocation_table<IsThrowing>();
    cmd_ = &empty_cmd;
  }
};
} // namespace tables

/// A union which makes the pointer to the heap object share the
/// same space with the internal capacity.
/// The storage type is distinguished by multiple versions of the
/// control and vtable.
// 内联区和外部指针复用同一起始地址，布局需满足策略指定的对齐。
template <typename Capacity, typename = void>
struct internal_capacity {
  /// We extend the union through a technique similar to the tail object hack
  typedef union {
    /// Tag to access the structure in a type-safe way
    // 提供统一的擦除访问入口。
    data_accessor accessor_;
    /// The internal capacity we use to allocate in-place
    // 按容量策略预留字节，实际占用还可能包含对齐填充。
    struct alignas(Capacity::alignment) {
      unsigned char data[Capacity::capacity];
    } capacity_;
  } type;
};
// 即使请求容量小于一个指针也要保留完整访问槽。
template <typename Capacity>
struct internal_capacity<
    Capacity, std::enable_if_t<(Capacity::capacity < sizeof(void*))>> {
  typedef struct {
    /// Tag to access the structure in a type-safe way
    // 最小布局仍可保存外部地址，实际容量由该结构大小决定。
    data_accessor accessor_;
  } type;
};

// 将具体布局隐藏在统一的取址和容量接口之后。
template <typename Capacity>
class internal_capacity_holder {
  // Tag to access the structure in a type-safe way
  // 每个拥有型包装器独立保存这一段存储。
  typename internal_capacity<Capacity>::type storage_;

public:
  // 构造存储持有者时尚未在其中创建目标。
  constexpr internal_capacity_holder() = default;

  // 可写入口用于构造、移交和销毁。
  FU2_DETAIL_CXX14_CONSTEXPR data_accessor* opaque_ptr() noexcept {
    return &storage_.accessor_;
  }
  // 从常量包装器取址时保留只读约束。
  constexpr data_accessor const* opaque_ptr() const noexcept {
    return &storage_.accessor_;
  }
  // 易变目标的访问器同样携带易变限定。
  FU2_DETAIL_CXX14_CONSTEXPR data_accessor volatile*
  opaque_ptr() volatile noexcept {
    return &storage_.accessor_;
  }
  // 同时保留只读和易变约束，供相应签名分派。
  constexpr data_accessor const volatile* opaque_ptr() const volatile noexcept {
    return &storage_.accessor_;
  }

  // 返回布局实际占用字节数，可能大于策略声明的容量。
  static constexpr std::size_t capacity() noexcept {
    return sizeof(storage_);
  }
};

/// An owning erasure
// 拥有型擦除层将内联存储与管理表绑定，负责目标的完整寿命。
template <bool IsOwning /* = true*/, typename Config, typename Property>
class erasure : internal_capacity_holder<typename Config::capacity> {
  // 不同容量的实例需要互访源表和存储，才能执行跨配置转移。
  template <bool, typename, typename>
  friend class erasure;
  template <std::size_t, typename, typename...>
  friend class operator_impl;

  // 相同签名和异常策略共享表类型，不要求内部容量相同。
  using vtable_t = tables::vtable<Property>;

  // 当前表决定存储中是内联目标、堆指针还是空状态。
  vtable_t vtable_;

public:
  /// Returns the capacity of this erasure
  // 向命令和调用入口传递本实例实际可用的字节数。
  static constexpr std::size_t capacity() noexcept {
    return internal_capacity_holder<typename Config::capacity>::capacity();
  }

  // 默认构造先设空，析构无需检查未初始化的目标字节。
  FU2_DETAIL_CXX14_CONSTEXPR erasure() noexcept {
    vtable_.set_empty();
  }

  // 显式空指针与默认构造采用相同的空表。
  FU2_DETAIL_CXX14_CONSTEXPR erasure(std::nullptr_t) noexcept {
    vtable_.set_empty();
  }

  // 移动构造由源表移交目标，完成后源实例可安全析构。
  FU2_DETAIL_CXX14_CONSTEXPR
  erasure(erasure&& right) noexcept(Property::is_strong_exception_guaranteed) {
    right.vtable_.move(vtable_, right.opaque_ptr(), right.capacity(),
                       this->opaque_ptr(), capacity());
  }

  // 复制构造在本实例中重建目标，源实例仍持有原对象。
  FU2_DETAIL_CXX14_CONSTEXPR erasure(erasure const& right) {
    right.vtable_.copy(vtable_, right.opaque_ptr(), right.capacity(),
                       this->opaque_ptr(), capacity());
  }

  // 跨配置先按值接收源实例，再按两端容量执行移动。
  template <typename OtherConfig>
  FU2_DETAIL_CXX14_CONSTEXPR
  erasure(erasure<true, OtherConfig, Property> right) noexcept(
      Property::is_strong_exception_guaranteed) {
    right.vtable_.move(vtable_, right.opaque_ptr(), right.capacity(),
                       this->opaque_ptr(), capacity());
  }

  // 无需检查空值的目标直接与分配器一起封装。
  template <typename T, typename Allocator = std::allocator<std::decay_t<T>>>
  FU2_DETAIL_CXX14_CONSTEXPR erasure(std::false_type /*use_bool_op*/,
                                     T&& callable,
                                     Allocator&& allocator_ = Allocator{}) {
    // 由配置选择可复制或仅移动的包装类型，再交给管理表选择存储。
    vtable_t::init(vtable_,
                   type_erasure::make_box(
                       std::integral_constant<bool, Config::is_copyable>{},
                       std::forward<T>(callable),
                       std::forward<Allocator>(allocator_)),
                   this->opaque_ptr(), capacity());
  }
  // 支持空值传播时先判断目标，再决定是否需要保存对象。
  template <typename T, typename Allocator = std::allocator<std::decay_t<T>>>
  FU2_DETAIL_CXX14_CONSTEXPR erasure(std::true_type /*use_bool_op*/,
                                     T&& callable,
                                     Allocator&& allocator_ = Allocator{}) {
    // 在转发可能消耗目标之前检查其布尔值。
    if (!!callable) {
      // 有效目标才构造包装对象并取得存储。
      vtable_t::init(vtable_,
                     type_erasure::make_box(
                         std::integral_constant<bool, Config::is_copyable>{},
                         std::forward<T>(callable),
                         std::forward<Allocator>(allocator_)),
                     this->opaque_ptr(), capacity());
    } else {
      // 无效目标直接设空，不为它分配空间。
      vtable_.set_empty();
    }
  }

  // 析构后不会再调用本实例，只需销毁现有目标。
  ~erasure() {
    vtable_.weak_destroy(this->opaque_ptr(), capacity());
  }

  // 赋空后实例仍可查询或再次赋值，必须同步切换到空表。
  FU2_DETAIL_CXX14_CONSTEXPR erasure&
  operator=(std::nullptr_t) noexcept(Property::is_strong_exception_guaranteed) {
    vtable_.destroy(this->opaque_ptr(), capacity());
    return *this;
  }

  // 移动赋值先放弃原目标，再接收源实例持有的资源。
  FU2_DETAIL_CXX14_CONSTEXPR erasure& operator=(erasure&& right) noexcept(
      Property::is_strong_exception_guaranteed) {
    // 旧表尚未被覆盖，必须用它释放旧目标。
    vtable_.weak_destroy(this->opaque_ptr(), capacity());
    // 按源表重建本端表示，完成移交后源表置空。
    right.vtable_.move(vtable_, right.opaque_ptr(), right.capacity(),
                       this->opaque_ptr(), capacity());
    return *this;
  }

  // 复制赋值先销毁旧值，复制失败时此处没有旧值可供恢复。
  FU2_DETAIL_CXX14_CONSTEXPR erasure& operator=(erasure const& right) {
    vtable_.weak_destroy(this->opaque_ptr(), capacity());
    // 由源类型的复制命令建立独立目标。
    right.vtable_.copy(vtable_, right.opaque_ptr(), right.capacity(),
                       this->opaque_ptr(), capacity());
    return *this;
  }

  // 跨配置赋值从按值参数移入，允许目标容量与来源不同。
  template <typename OtherConfig>
  FU2_DETAIL_CXX14_CONSTEXPR erasure&
  operator=(erasure<true, OtherConfig, Property> right) noexcept(
      Property::is_strong_exception_guaranteed) {
    // 释放旧存储后再按新目标的要求选择位置。
    vtable_.weak_destroy(this->opaque_ptr(), capacity());
    right.vtable_.move(vtable_, right.opaque_ptr(), right.capacity(),
                       this->opaque_ptr(), capacity());
    return *this;
  }

  // 直接替换可调用对象时同时替换用于堆分配的分配器。
  template <typename T, typename Allocator = std::allocator<std::decay_t<T>>>
  void assign(std::false_type /*use_bool_op*/, T&& callable,
              Allocator&& allocator_ = {}) {
    // 原目标必须由原管理入口清理。
    vtable_.weak_destroy(this->opaque_ptr(), capacity());
    // 新目标按当前包装器的复制策略封装，重新绑定管理入口。
    vtable_t::init(vtable_,
                   type_erasure::make_box(
                       std::integral_constant<bool, Config::is_copyable>{},
                       std::forward<T>(callable),
                       std::forward<Allocator>(allocator_)),
                   this->opaque_ptr(), capacity());
  }

  // 有空状态的目标走条件赋值，避免把空函数包装成有效闭包。
  template <typename T, typename Allocator = std::allocator<std::decay_t<T>>>
  void assign(std::true_type /*use_bool_op*/, T&& callable,
              Allocator&& allocator_ = {}) {
    // 有效时转交无条件赋值重载，不再重复检查。
    if (!!callable) {
      assign(std::false_type{}, std::forward<T>(callable),
             std::forward<Allocator>(allocator_));
    } else {
      // 无效时清理旧值并重置表。
      operator=(nullptr);
    }
  }

  /// Returns true when the erasure doesn't hold any erased object
  // 拥有型实例通过命令表查询空状态。
  constexpr bool empty() const noexcept {
    return vtable_.empty();
  }

  /// Invoke the function of the erasure at the given index
  ///
  /// We define this out of class to be able to forward the qualified
  /// erasure correctly.
  // 将存储地址和实际容量放在用户实参之前传给选定入口。
  template <std::size_t Index, typename Erasure, typename... Args>
  static constexpr decltype(auto) invoke(Erasure&& erasure, Args&&... args) {
    auto const capacity = erasure.capacity();
    // 调用本身同步执行，排队和线程切换由持有包装器的上层负责。
    return erasure.vtable_.template invoke<Index>(
        std::forward<Erasure>(erasure).opaque_ptr(), capacity,
        std::forward<Args>(args)...);
  }
};

// A non owning erasure
// 视图仅保存调用入口及借用地址，不管理被调用对象的寿命。
template </*bool IsOwning = false, */ typename Config, bool IsThrowing,
          bool HasStrongExceptGuarantee, typename... Args>
class erasure<false, Config,
              property<IsThrowing, HasStrongExceptGuarantee, Args...>> {
  template <bool, typename, typename>
  friend class erasure;
  template <std::size_t, typename, typename...>
  friend class operator_impl;

  // 跨配置视图需要保持相同的异常约束与签名包。
  using property_t = property<IsThrowing, HasStrongExceptGuarantee, Args...>;

  // 根据签名数选用单入口或共享元组。
  using invoke_table_t = invocation_table::invoke_table<Args...>;
  // 这里没有用于销毁外部目标的管理命令。
  typename invoke_table_t::type invoke_table_;

  /// The internal pointer to the non owned object
  // 地址为空表示没有借用目标，非空也不能证明外部对象仍存活。
  data_accessor view_;

public:
  // NOLINTNEXTLINE(cppcoreguidlines-pro-type-member-init)
  // 默认视图同时安装空调用入口并清空地址。
  constexpr erasure() noexcept
      : invoke_table_(
            invoke_table_t::template get_empty_invocation_table<IsThrowing>()),
        view_(nullptr) {
  }

  // NOLINTNEXTLINE(cppcoreguidlines-pro-type-member-init)
  // 从空指针构造时也保证调用失败路径有明确入口。
  constexpr erasure(std::nullptr_t) noexcept
      : invoke_table_(
            invoke_table_t::template get_empty_invocation_table<IsThrowing>()),
        view_(nullptr) {
  }

  // NOLINTNEXTLINE(cppcoreguidlines-pro-type-member-init)
  // 移动构造只复制表与地址，此处没有把源视图置空。
  constexpr erasure(erasure&& right) noexcept
      : invoke_table_(right.invoke_table_), view_(right.view_) {
  }

  // 复制视图后双方指向同一个外部目标。
  constexpr erasure(erasure const& /*right*/) = default;

  // 跨配置构造沿用来源视图的入口和地址。
  template <typename OtherConfig>
  // NOLINTNEXTLINE(cppcoreguidlines-pro-type-member-init)
  constexpr erasure(erasure<false, OtherConfig, property_t> right) noexcept
      : invoke_table_(right.invoke_table_), view_(right.view_) {
  }

  // 不做空值探测时按衰变后的目标类型选取恢复函数。
  template <typename T>
  // NOLINTNEXTLINE(cppcoreguidlines-pro-type-member-init)
  constexpr erasure(std::false_type /*use_bool_op*/, T&& object)
      : invoke_table_(invoke_table_t::template get_invocation_view_table_of<
                      std::decay_t<T>>()),
        // 对象借用其地址，函数指针直接保存其值。
        view_(address_taker<std::decay_t<T>>::take(std::forward<T>(object))) {
  }
  // 需要判断目标有效性时沿用条件赋值逻辑。
  template <typename T>
  // NOLINTNEXTLINE(cppcoreguidlines-pro-type-member-init)
  FU2_DETAIL_CXX14_CONSTEXPR erasure(std::true_type use_bool_op, T&& object) {
    this->assign(use_bool_op, std::forward<T>(object));
  }

  // 销毁视图不会析构被借用的对象。
  ~erasure() = default;

  // 清空视图需要同时撤销原调用入口和原地址。
  constexpr erasure&
  operator=(std::nullptr_t) noexcept(HasStrongExceptGuarantee) {
    invoke_table_ =
        invoke_table_t::template get_empty_invocation_table<IsThrowing>();
    // 空状态查询直接读取此指针。
    view_.ptr_ = nullptr;
    return *this;
  }

  // 移动赋值先复制两项借用信息，再解除源视图的绑定。
  constexpr erasure& operator=(erasure&& right) noexcept {
    invoke_table_ = right.invoke_table_;
    view_ = right.view_;
    // 与上面的移动构造不同，这条路径显式清空源视图。
    right = nullptr;
    return *this;
  }

  // 复制赋值只改变当前视图的绑定。
  constexpr erasure& operator=(erasure const& /*right*/) = default;

  // 此模板形参写为拥有型实例，函数体却访问视图字段，不能据此推断支持所有权转换。
  template <typename OtherConfig>
  constexpr erasure&
  operator=(erasure<true, OtherConfig, property_t> right) noexcept {
    invoke_table_ = right.invoke_table_;
    view_ = right.view_;
    return *this;
  }

  // 重新绑定时将恢复入口与新地址配对，旧目标仍由外部管理。
  template <typename T>
  constexpr void assign(std::false_type /*use_bool_op*/, T&& callable) {
    invoke_table_ = invoke_table_t::template get_invocation_view_table_of<
        std::decay_t<T>>();
    // 取址方式必须与该类型的恢复入口一致。
    view_.assign_ptr(
        address_taker<std::decay_t<T>>::take(std::forward<T>(callable)));
  }
  // 可判空目标在借用前先检查有效性。
  template <typename T>
  constexpr void assign(std::true_type /*use_bool_op*/, T&& callable) {
    // 有效时绑定新目标，无效时清掉原来的借用关系。
    if (!!callable) {
      assign(std::false_type{}, std::forward<T>(callable));
    } else {
      operator=(nullptr);
    }
  }

  /// Returns true when the erasure doesn't hold any erased object
  // 视图只按保存的地址判空，不访问外部目标。
  constexpr bool empty() const noexcept {
    return view_.ptr_ == nullptr;
  }

  // 视图按签名索引取入口，无需传递内联空间。
  template <std::size_t Index, typename Erasure, typename... T>
  static constexpr decltype(auto) invoke(Erasure&& erasure, T&&... args) {
    auto thunk = invoke_table_t::template fetch<Index>(erasure.invoke_table_);
    // 容量传零，入口通过视图地址恢复目标后直接调用。
    return thunk(&(erasure.view_), 0UL, std::forward<T>(args)...);
  }
};
} // namespace type_erasure

/// Deduces to a true_type if the type T provides the given signature and the
/// signature is noexcept correct callable.
// 检查单个签名时先验证目标能接收实参，再检查异常限定。
template <typename T, typename Signature,
          typename Trait =
              type_erasure::invocation_table::function_trait<Signature>>
struct accepts_one
    : detail::lazy_and< // both are std::integral_constant
          invocation::can_invoke<typename Trait::template callable<T>,
                                 typename Trait::arguments>,
          invocation::is_noexcept_correct<Trait::is_noexcept::value,
                                          typename Trait::template callable<T>,
                                          typename Trait::arguments>> {};

/// Deduces to a true_type if the type T provides all signatures
// 任一签名不能匹配时默认拒绝整个目标。
template <typename T, typename Signatures, typename = void>
struct accepts_all : std::false_type {};
// 只有每个签名的检查都通过，参数包替换才成立。
template <typename T, typename... Signatures>
struct accepts_all<
    T, identity<Signatures...>,
    void_t<std::enable_if_t<accepts_one<T, Signatures>::value>...>>
    : std::true_type {};

// 空值传播有三种策略，分别跳过探测、只认指定类型或检测布尔转换。
#if defined(FU2_HAS_NO_EMPTY_PROPAGATION)
template <typename T>
struct use_bool_op : std::false_type {};
#elif defined(FU2_HAS_LIMITED_EMPTY_PROPAGATION)
/// Implementation for use_bool_op based on the behaviour of std::function,
/// propagating empty state for pointers, `std::function` and
/// `fu2::detail::function` types only.
// 受限策略下普通函数对象即便可转为布尔值也不主动探测。
template <typename T>
struct use_bool_op : std::false_type {};

#if !defined(FU2_HAS_NO_FUNCTIONAL_HEADER)
// 标准函数包装器可将自身空状态传递给新包装器。
template <typename Signature>
struct use_bool_op<std::function<Signature>> : std::true_type {};
#endif

// 同库包装器沿用自身的有效性检查。
template <typename Config, typename Property>
struct use_bool_op<function<Config, Property>> : std::true_type {};

// 指针和成员指针都可能为空，绑定前须判断。
template <typename T>
struct use_bool_op<T*> : std::true_type {};

template <typename Class, typename T>
struct use_bool_op<T Class::*> : std::true_type {};
#else
// 默认策略先假定目标无法转换为布尔值。
template <typename T, typename = void>
struct has_bool_op : std::false_type {};
// 显式布尔转换成立时才启用条件构造和赋值。
template <typename T>
struct has_bool_op<T, void_t<decltype(bool(std::declval<T>()))>>
    : std::true_type {
#ifndef NDEBUG
  static_assert(!std::is_pointer<T>::value,
                "Missing deduction for function pointer!");
#endif
};

/// Deduces to a true_type if the type T is implementing operator bool()
/// or if the type is convertible to bool directly, this also implements an
/// optimizations for function references `void(&)()` which are can never
/// be null and for such a conversion to bool would never return false.
// 通用目标沿用探测结果，函数指针由下面的特化直接识别。
template <typename T>
struct use_bool_op : has_bool_op<T> {};

// 各种限定的函数指针都要检查空地址。
#define FU2_DEFINE_USE_OP_TRAIT(CONST, VOLATILE, NOEXCEPT)                     \
  template <typename Ret, typename... Args>                                    \
  struct use_bool_op<Ret (*CONST VOLATILE)(Args...) NOEXCEPT>                  \
      : std::true_type {};

FU2_DETAIL_EXPAND_CV(FU2_DEFINE_USE_OP_TRAIT)
#undef FU2_DEFINE_USE_OP_TRAIT

// 函数本体无需判空，避免把它与可为空的函数指针混同。
template <typename Ret, typename... Args>
struct use_bool_op<Ret(Args...)> : std::false_type {};

// 无异常函数类型也按函数本体处理。
#if defined(FU2_HAS_CXX17_NOEXCEPT_FUNCTION_TYPE)
template <typename Ret, typename... Args>
struct use_bool_op<Ret(Args...) noexcept> : std::false_type {};
#endif
#endif // FU2_HAS_NO_EMPTY_PROPAGATION

// 只有要求可复制且拥有目标时，才强制目标可复制构造。
template <typename Config, typename T>
struct assert_wrong_copy_assign {
  static_assert(!Config::is_owning || !Config::is_copyable ||
                    std::is_copy_constructible<std::decay_t<T>>::value,
                "Can't wrap a non copyable object into a unique function!");

  using type = void;
};

// 启用强异常约束时要求目标移动构造和析构都不抛异常。
template <bool IsStrongExceptGuaranteed, typename T>
struct assert_no_strong_except_guarantee {
  static_assert(
      !IsStrongExceptGuaranteed ||
          (std::is_nothrow_move_constructible<T>::value &&
           std::is_nothrow_destructible<T>::value),
      "Can't wrap a object an object that has no strong exception guarantees "
      "if this is required by the wrapper!");

  using type = void;
};

/// SFINAES out if the given callable is not copyable correct to the left one.
// 目的包装器若要求可复制，来源也必须允许复制。
template <typename LeftConfig, typename RightConfig>
using enable_if_copyable_correct_t =
    std::enable_if_t<(!LeftConfig::is_copyable || RightConfig::is_copyable)>;

// 直接转换只接受所有权模式一致的两种配置。
template <typename LeftConfig, typename RightConfig>
using is_owning_correct =
    std::integral_constant<bool,
                           (LeftConfig::is_owning == RightConfig::is_owning)>;

/// SFINAES out if the given function2 is not owning correct to this one
// 所有权不合时从候选集中移除相应的跨配置重载。
template <typename LeftConfig, typename RightConfig>
using enable_if_owning_correct_t =
    std::enable_if_t<is_owning_correct<LeftConfig, RightConfig>::value>;

// 公共包装器从索引零开始继承签名重载，具体存储交由擦除层实现。
template <typename Config, bool IsThrowing, bool HasStrongExceptGuarantee,
          typename... Args>
class function<Config, property<IsThrowing, HasStrongExceptGuarantee, Args...>>
    : type_erasure::invocation_table::operator_impl<
          0U,
          function<Config,
                   property<IsThrowing, HasStrongExceptGuarantee, Args...>>,
          Args...> {

  // 允许兼容配置直接访问另一包装器的内部表示。
  template <typename, typename>
  friend class function;

  // 各签名的调用运算符需要取得私有存储以完成分派。
  template <std::size_t, typename, typename...>
  friend class type_erasure::invocation_table::operator_impl;

  // 将签名和异常策略合并为兼容性判断的依据。
  using property_t = property<IsThrowing, HasStrongExceptGuarantee, Args...>;
  // 根据所有权选择管理目标寿命或只借用地址。
  using erasure_t =
      type_erasure::erasure<Config::is_owning, Config, property_t>;

  // 普通可调用对象必须匹配包装器声明的全部签名。
  template <typename T>
  using enable_if_can_accept_all_t =
      std::enable_if_t<accepts_all<std::decay_t<T>, identity<Args...>>::value>;

  // 默认不把任意对象视为可直接转换的同库包装器。
  template <typename Function, typename = void>
  struct is_convertible_to_this : std::false_type {};
  // 调用属性相同且复制与所有权约束均通过时允许直接转换。
  template <typename RightConfig>
  struct is_convertible_to_this<
      function<RightConfig, property_t>,
      void_t<enable_if_copyable_correct_t<Config, RightConfig>,
             enable_if_owning_correct_t<Config, RightConfig>>>
      : std::true_type {};

  // 兼容包装器优先走内部转换，避免再包裹一层。
  template <typename T>
  using enable_if_not_convertible_to_this =
      std::enable_if_t<!is_convertible_to_this<std::decay_t<T>>::value>;

  // 带分配器的构造入口只对拥有型配置开放。
  template <typename T>
  using enable_if_owning_t =
      std::enable_if_t<std::is_same<T, T>::value && Config::is_owning>;

  // 对实际保存的衰变类型检查复制能力。
  template <typename T>
  using assert_wrong_copy_assign_t =
      typename assert_wrong_copy_assign<Config, std::decay_t<T>>::type;

  // 对最终保存类型检查移动和销毁的异常要求。
  template <typename T>
  using assert_no_strong_except_guarantee_t =
      typename assert_no_strong_except_guarantee<HasStrongExceptGuarantee,
                                                 std::decay_t<T>>::type;

  // 调用、判空和资源释放都使用这一份内部状态。
  erasure_t erasure_;

public:
  /// Default constructor which empty constructs the function
  // 默认构造为空，析构按擦除层的所有权策略收尾。
  function() = default;
  ~function() = default;

  // 同类型复制能力还受调用运算符基类约束。
  explicit FU2_DETAIL_CXX14_CONSTEXPR
  function(function const& /*right*/) = default;
  // 同类型移动沿用拥有型或视图各自的转移语义。
  explicit FU2_DETAIL_CXX14_CONSTEXPR function(function&& /*right*/) = default;

  /// Copy construction from another copyable function
  // 从其他配置的常量引用构造要求来源可复制。
  template <typename RightConfig,
            std::enable_if_t<RightConfig::is_copyable>* = nullptr,
            enable_if_copyable_correct_t<Config, RightConfig>* = nullptr,
            enable_if_owning_correct_t<Config, RightConfig>* = nullptr>
  FU2_DETAIL_CXX14_CONSTEXPR
  function(function<RightConfig, property_t> const& right)
      : erasure_(right.erasure_) {
  }

  /// Move construction from another function
  // 从兼容右值构造时转移内部状态，允许放弃复制能力。
  template <typename RightConfig,
            enable_if_copyable_correct_t<Config, RightConfig>* = nullptr,
            enable_if_owning_correct_t<Config, RightConfig>* = nullptr>
  FU2_DETAIL_CXX14_CONSTEXPR function(function<RightConfig, property_t>&& right)
      : erasure_(std::move(right.erasure_)) {
  }

  /// Construction from a callable object which overloads the `()` operator
  // 绑定普通目标前验证全部签名及存储约束，再按目标类型选择空值策略。
  template <typename T, //
            enable_if_not_convertible_to_this<T>* = nullptr,
            enable_if_can_accept_all_t<T>* = nullptr,
            assert_wrong_copy_assign_t<T>* = nullptr,
            assert_no_strong_except_guarantee_t<T>* = nullptr>
  FU2_DETAIL_CXX14_CONSTEXPR function(T&& callable)
      : erasure_(use_bool_op<unrefcv_t<T>>{}, std::forward<T>(callable)) {
  }
  // 显式分配器与目标一同转发，供内联空间不足时申请存储。
  template <typename T, typename Allocator, //
            enable_if_not_convertible_to_this<T>* = nullptr,
            enable_if_can_accept_all_t<T>* = nullptr,
            enable_if_owning_t<T>* = nullptr,
            assert_wrong_copy_assign_t<T>* = nullptr,
            assert_no_strong_except_guarantee_t<T>* = nullptr>
  FU2_DETAIL_CXX14_CONSTEXPR function(T&& callable, Allocator&& allocator_)
      : erasure_(use_bool_op<unrefcv_t<T>>{}, std::forward<T>(callable),
                 std::forward<Allocator>(allocator_)) {
  }

  /// Empty constructs the function
  // 显式空值只建立空状态，不构造可调用目标。
  FU2_DETAIL_CXX14_CONSTEXPR function(std::nullptr_t np) : erasure_(np) {
  }

  // 同类型复制赋值受基类复制策略限制。
  function& operator=(function const& /*right*/) = default;
  // 移动赋值由成员先处理旧目标再接收新状态。
  function& operator=(function&& /*right*/) = default;

  /// Copy assigning from another copyable function
  // 跨配置复制赋值既要允许读取源副本，也要保持所有权一致。
  template <typename RightConfig,
            std::enable_if_t<RightConfig::is_copyable>* = nullptr,
            enable_if_copyable_correct_t<Config, RightConfig>* = nullptr,
            enable_if_owning_correct_t<Config, RightConfig>* = nullptr>
  function& operator=(function<RightConfig, property_t> const& right) {
    // 目标内部负责清理旧值，来源保留自己的状态。
    erasure_ = right.erasure_;
    return *this;
  }

  /// Move assigning from another function
  // 兼容配置的右值可将内部表示移给当前实例。
  template <typename RightConfig,
            enable_if_copyable_correct_t<Config, RightConfig>* = nullptr,
            enable_if_owning_correct_t<Config, RightConfig>* = nullptr>
  function& operator=(function<RightConfig, property_t>&& right) {
    // 使用移动路径，避免要求仅移动闭包提供副本。
    erasure_ = std::move(right.erasure_);
    return *this;
  }

  /// Move assigning from a callable object
  // 普通目标赋值与构造采用相同的签名及异常约束。
  template <typename T, // ...
            enable_if_not_convertible_to_this<T>* = nullptr,
            enable_if_can_accept_all_t<T>* = nullptr,
            assert_wrong_copy_assign_t<T>* = nullptr,
            assert_no_strong_except_guarantee_t<T>* = nullptr>
  function& operator=(T&& callable) {
    // 先由类型选择是否传播空值，再由内部实现执行替换。
    erasure_.assign(use_bool_op<unrefcv_t<T>>{}, std::forward<T>(callable));
    return *this;
  }

  /// Clears the function
  // 赋空只解除当前绑定，拥有型实例还会释放旧资源。
  function& operator=(std::nullptr_t np) {
    erasure_ = np;
    return *this;
  }

  /// Returns true when the function is empty
  // 查询当前是否缺少目标，不触发实际调用。
  bool empty() const noexcept {
    return erasure_.empty();
  }

  /// Returns true when the function isn't empty
  // 显式布尔判断为真表示已绑定，视图仍需外部保证寿命。
  explicit operator bool() const noexcept {
    return !empty();
  }

  /// Assigns a new target with an optional allocator
  // 指定分配器替换目标时连同空值策略一起传给内部赋值入口。
  template <typename T, typename Allocator = std::allocator<std::decay_t<T>>,
            enable_if_not_convertible_to_this<T>* = nullptr,
            enable_if_can_accept_all_t<T>* = nullptr,
            assert_wrong_copy_assign_t<T>* = nullptr,
            assert_no_strong_except_guarantee_t<T>* = nullptr>
  void assign(T&& callable, Allocator&& allocator_ = Allocator{}) {
    erasure_.assign(use_bool_op<unrefcv_t<T>>{}, std::forward<T>(callable),
                    std::forward<Allocator>(allocator_));
  }

  /// Swaps this function with the given function
  // 通过三次移动交换绑定，支持不能复制的目标。
  void swap(function& other) noexcept(HasStrongExceptGuarantee) {
    // 自交换直接返回，避免把同一资源当成两份独立状态移交。
    if (&other == this) {
      return;
    }

    // 暂存对方后再覆盖其位置，最后接回暂存值。
    function cache = std::move(other);
    other = std::move(*this);
    *this = std::move(cache);
  }

  /// Swaps the left function with the right one
  // 非成员交换转交给相同的成员实现。
  friend void swap(function& left,
                   function& right) noexcept(HasStrongExceptGuarantee) {
    left.swap(right);
  }

  /// Calls the wrapped callable object
  // 将所有继承的调用重载公开，实参决定最终使用的表下标。
  using type_erasure::invocation_table::operator_impl<
      0U, function<Config, property_t>, Args...>::operator();
};

// 右侧为空指针时按包装器是否为空判断相等。
template <typename Config, typename Property>
bool operator==(function<Config, Property> const& f, std::nullptr_t) {
  return !bool(f);
}

// 与空指针不等表示当前存在绑定。
template <typename Config, typename Property>
bool operator!=(function<Config, Property> const& f, std::nullptr_t) {
  return bool(f);
}

// 左侧为空指针时沿用同一个空状态判断。
template <typename Config, typename Property>
bool operator==(std::nullptr_t, function<Config, Property> const& f) {
  return !bool(f);
}

// 反向不等比较同样只检查绑定状态。
template <typename Config, typename Property>
bool operator!=(std::nullptr_t, function<Config, Property> const& f) {
  return bool(f);
}

// Default intended object size of the function
// 默认布局按三十二字节预算计算，实际尺寸还受对齐影响。
using object_size = std::integral_constant<std::size_t, 32U>;
} // namespace detail
} // namespace abi_400

/// Can be passed to function_base as template argument which causes
/// the internal small buffer to be sized according to the given size,
/// and aligned with the given alignment.
// 自定义内联容量时可同时指定存储对齐。
template <std::size_t Capacity,
          std::size_t Alignment = alignof(std::max_align_t)>
struct capacity_fixed {
  // 字节预算要容纳目标及其分配器状态。
  static constexpr std::size_t capacity = Capacity;
  // 对齐决定内联区起点约束，未指定时采用默认最大对齐。
  static constexpr std::size_t alignment = Alignment;
};

/// Default capacity for small functor optimization
// 从默认预算扣除管理和调用两个指针位置，余量作为内联容量。
struct capacity_default
    : capacity_fixed<detail::object_size::value - (2 * sizeof(void*))> {};

/// Can be passed to function_base as template argument which causes
/// the internal small buffer to be removed from the callable wrapper.
/// The owning function_base will then allocate memory for every object
/// it applies a type erasure on.
// 零预算仍保留最小访问槽，是否内联以实际布局能否放下完整包装对象为准。
struct capacity_none : capacity_fixed<0UL> {};

/// Can be passed to function_base as template argument which causes
/// the internal small buffer to be sized such that it can hold
/// the given object without allocating memory for an applied type erasure.
// 按给定类型估算容量，额外的有状态分配器仍可能导致堆分配。
template <typename T>
struct capacity_can_hold {
  // 以该类型的对象大小作为字节预算。
  static constexpr std::size_t capacity = sizeof(T);
  // 使预留区满足该类型的对齐要求。
  static constexpr std::size_t alignment = alignof(T);
};

/// An adaptable function wrapper base for arbitrary functional types.
///
/// \tparam IsOwning Is true when the type erasure shall be owning the object.
///
/// \tparam IsCopyable Defines whether the function is copyable or not
///
/// \tparam Capacity Defines the internal capacity of the function
///                  for small functor optimization.
///                  The size of the whole function object will be the capacity
///                  plus the size of two pointers. If the capacity is zero,
///                  the size will increase through one additional pointer
///                  so the whole object has the size of 3 * sizeof(void*).
///                  The type which is passed to the Capacity template parameter
///                  shall provide a capacity and alignment member which
///                  looks like the following example:
/// ```cpp
/// struct my_capacity {
///   static constexpr std::size_t capacity = sizeof(my_type);
///   static constexpr std::size_t alignment = alignof(my_type);
/// };
/// ```
///
/// \tparam IsThrowing Defines whether the function throws an exception on
///                    empty function call, `std::abort` is called otherwise.
///
/// \tparam HasStrongExceptGuarantee Defines whether all objects satisfy the
///                                  strong exception guarantees,
///                                  which means the function type will satisfy
///                                  the strong exception guarantees too.
///
/// \tparam Signatures Defines the signature of the callable wrapper
///
// 统一入口把所有权和容量交给存储配置，把失败策略及签名交给调用属性。
template <bool IsOwning, bool IsCopyable, typename Capacity, bool IsThrowing,
          bool HasStrongExceptGuarantee, typename... Signatures>
using function_base = detail::function<
    detail::config<IsOwning, IsCopyable, Capacity>,
    detail::property<IsThrowing, HasStrongExceptGuarantee, Signatures...>>;

/// An owning copyable function wrapper for arbitrary callable types.
// 普通包装器拥有目标，复制时可生成独立副本。
template <typename... Signatures>
using function = function_base<true, true, capacity_default, //
                               true, false, Signatures...>;

/// An owning non copyable function wrapper for arbitrary callable types.
// neorados 的 WatchCB 采用此类型，移动移交所有权后仍可由接收方多次调用。
// RADOS::watch_ 将通知回调移入 LingerOp，另用完成回调报告注册结果，注册失败时先取消再返回零 cookie。
// Objecter 在锁内检查取消状态，已取消则跳过通知或错误回调，否则放锁后调用。
// 跳过回调或回调正常返回后，finished_async 都会持有 watch_lock 弹出队首的在途时间戳。
template <typename... Signatures>
using unique_function = function_base<true, false, capacity_default, //
                                      true, false, Signatures...>;

/// A non owning copyable function wrapper for arbitrary callable types.
// 视图可复制借用关系，不能延长外部闭包或其捕获对象的寿命。
template <typename... Signatures>
using function_view = function_base<false, true, capacity_default, //
                                    true, false, Signatures...>;

// 仅在支持异常时对外提供空调用异常类型。
#if !defined(FU2_HAS_DISABLED_EXCEPTIONS)
/// Exception type that is thrown when invoking empty function objects
/// and exception support isn't disabled.
///
/// Exception support is enabled if
/// the template parameter 'Throwing' is set to true (default).
///
/// This type will default to std::bad_function_call if the
/// functional header is used, otherwise the library provides its own type.
///
/// You may disable the inclusion of the functional header
/// through defining `FU2_WITH_NO_FUNCTIONAL_HEADER`.
///
using detail::type_erasure::invocation_table::bad_function_call;
#endif

/// Returns a callable object, which unifies all callable objects
/// that were passed to this function.
///
///   ```cpp
///   auto overloaded = fu2::overload([](std::true_type) { return true; },
///                                   [](std::false_type) { return false; });
///   ```
///
/// \param  callables A pack of callable objects with arbitrary signatures.
///
/// \returns          A callable object which exposes the
///
// 把多个可调用对象组合成一个重载集合，保留各自独立的捕获状态。
// call_once 持锁访问当前状态时，std::visit 只选中初始化、等待或读取已缓存结果中的一项。
template <typename... T>
constexpr auto overload(T&&... callables) {
  return detail::overloading::overload(std::forward<T>(callables)...);
}
} // namespace fu2

namespace std{
// 向标准库声明分配器感知能力，具体构造仍须匹配相应重载。
template <typename Config, typename Property, typename Alloc>
struct uses_allocator<
  ::fu2::detail::function<Config, Property>,
  Alloc
> : std::true_type {};
} // namespace std

#undef FU2_DETAIL_EXPAND_QUALIFIERS
#undef FU2_DETAIL_EXPAND_QUALIFIERS_NOEXCEPT
#undef FU2_DETAIL_EXPAND_CV
#undef FU2_DETAIL_EXPAND_CV_NOEXCEPT
#undef FU2_DETAIL_UNREACHABLE_INTRINSIC
#undef FU2_DETAIL_TRAP
#undef FU2_DETAIL_CXX14_CONSTEXPR

#endif // FU2_INCLUDED_FUNCTION2_HPP_
