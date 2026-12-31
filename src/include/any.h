// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2018 Adam C. Emerson <aemerson@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef INCLUDE_STATIC_ANY
#define INCLUDE_STATIC_ANY

#include <any>
#include <bit>
#include <cstddef>
#include <initializer_list>
#include <memory>
#include <typeinfo>
#include <type_traits>

#include <boost/smart_ptr/shared_ptr.hpp>
#include <boost/smart_ptr/make_shared.hpp>

namespace ceph {

namespace _any {

// Shared Functionality
// --------------------
//
// Common implementation details. Most functionality is here. We
// assume that destructors do not throw. Some of them might and
// they'll invoke terminate and that's fine.
//
// We are using the Curiously Recurring Template Pattern! We require
// that all classes inheriting from us provide:
//
//   - `static constexpr size_t capacity`: Maximum capacity. No object
//                                         larger than this may be
//                                         stored. `dynamic` for dynamic.
//   - `void* ptr() const noexcept`: returns a pointer to storage.
//                                   (`alloc_storage` must have been called.
//                                   `free_storage` must not have been called
//                                   since.)
//   - `void* alloc_storage(const std::size_t)`: allocate storage
//   - `void free_storage() noexcept`: free storage. Must be idempotent.
//
// We provide most of the public interface, as well as the operator function,
// cast_helper, and the type() call.

// Set `capacity` to this value to indicate that there is no fixed
// capacity.
//
// 全一的容量值表示按需分配，不能拿它声明内嵌数组。
inline constexpr std::size_t dynamic = ~0;

// Driver Function
// ---------------
//
// The usual type-erasure control function trick. This one is simpler
// than usual since we punt on moving and copying. We could dispense
// with this and just store a deleter and a pointer to a typeinfo, but
// that would be twice the space.
//
// Moved out here so the type of `func_t` isn't dependent on the
// enclosing class.
//
// 擦除具体类型后，容器仍需查询类型和结束对象生命周期。
enum class op { type, destroy };
// 为每种实际存储类型生成一个入口，第二个参数的含义由操作决定。
template<typename T>
inline void op_func(const op o, void* p) noexcept {
  static const std::type_info& type = typeid(T);
  switch (o) {
  // 查询时参数指向调用方的输出槽，只写入类型信息的地址。
  case op::type:
    *(reinterpret_cast<const std::type_info**>(p)) = &type;
    break;
  // 销毁时参数必须指向存活的对象，原始存储由另一层释放。
  case op::destroy:
    reinterpret_cast<T*>(p)->~T();
    break;
  }
}
// 用一个不抛异常的函数指针同时记录类型和析构方式。
using func_t = void (*)(const op, void* p) noexcept;

// The base class 
// --------------
//
// The `storage_t` parameter gives the type of the value that manages
// storage and allocation. We use it to create a protected data member
// (named `storage`). This allows us to sidestep the problem in
// initialization order where, where exposed constructors were using
// trying to allocate or free storage *before* the data members of the
// derived class were initialized.
//
// Making storage_t a member type of the derived class won't work, due
// to C++'s rules for nested types being *horrible*. Just downright
// *horrible*.
//
// 基类维护对象的生存期，派生类决定字节放在自身内部还是堆上。
template<typename D, typename storage_t>
class base {
  // Make definitions from our superclass visible
  // --------------------------------------------
  //
  // And check that they fit the requirements. At least those that are
  // statically checkable.
  //
  // 构造前用派生类给出的字节上限检查实际类型。
  static constexpr std::size_t capacity = D::capacity;

  // 取址用于转换和析构，两条路径都要求派生类取址不抛异常。
  void* ptr() const noexcept {
    static_assert(
      noexcept(static_cast<const D*>(this)->ptr()) &&
      std::is_same_v<decltype(static_cast<const D*>(this)->ptr()), void*>,
      "‘void* ptr() const noexcept’ missing from superclass");
    // 借用底层地址，所有权仍保留在存储成员中。
    return static_cast<const D*>(this)->ptr();
  }

  // 按实际对象大小申请字节区，返回时尚未构造对象。
  void* alloc_storage(const std::size_t z) {
    static_assert(
      std::is_same_v<decltype(static_cast<D*>(this)->alloc_storage(z)), void*>,
      "‘void* alloc_storage(const size_t)’ missing from superclass.");
    // 动态分配抛出的异常会进入 construct 的清理分支。
    return static_cast<D*>(this)->alloc_storage(z);
  }

  // 要求释放操作可在析构和异常清理中调用且不抛异常。
  void free_storage() noexcept {
    static_assert(
      noexcept(static_cast<D*>(this)->free_storage()) &&
      std::is_void_v<decltype(static_cast<D*>(this)->free_storage())>,
      "‘void free_storage() noexcept’ missing from superclass.");
    // 内嵌实现保留空间，堆实现放弃当前持有的数组。
    static_cast<D*>(this)->free_storage();
  }


  // Pile O' Templates
  // -----------------
  //
  // These are just verbose and better typed once than twice. They're
  // used for SFINAE and declaring noexcept.
  //
  // 默认把输入看作普通值，只有下面的原位构造标签例外。
  template<class T>
  struct is_in_place_type_helper : std::false_type {};
  // 识别携带目标类型的标签，避免把标签本身存进容器。
  template<class T>
  struct is_in_place_type_helper<std::in_place_type_t<T>> : std::true_type {};

  // 去掉引用和顶层限定后再判断，左值标签也能被识别。
  template<class T>
  static constexpr bool is_in_place_type_v =
    is_in_place_type_helper<std::decay_t<T>>::value;

  // SFINAE condition for value initialized
  // constructors/assigners. This is analogous to the standard's
  // requirement that this overload only participate in overload
  // resolution if std::decay_t<T> is not the same type as the
  // any-type, nor a specialization of std::in_place_type_t
  //
  // 排除容器自身和构造标签，让专用重载决定复制、移动或原位构造。
  template<typename T>
  using value_condition_t = std::enable_if_t<
    !std::is_same_v<std::decay_t<T>, D> &&
    !is_in_place_type_v<std::decay_t<T>>>;

  // This `noexcept` condition for value construction lets
  // `immobile_any`'s value constructor/assigner be noexcept, so long
  // as the type's copy or move constructor cooperates.
  //
  // 动态分配本身可能失败，只有定长存储且值构造不抛异常才承诺不抛。
  template<typename T>
  static constexpr bool value_noexcept_v =
    std::is_nothrow_constructible_v<std::decay_t<T>, T> && capacity != dynamic;

  // SFINAE condition for in-place constructors/assigners
  //
  // 按衰变后的目标类型检查构造参数，容器不会直接保存引用成员。
  template<typename T, typename... Args>
  using in_place_condition_t = std::enable_if_t<std::is_constructible_v<
						  std::decay_t<T>, Args...>>;

  // Analogous to the above. Give noexcept to immobile_any::emplace
  // when possible.
  //
  // 原位构造的异常约定同时取决于实参和是否需要分配存储。
  template<typename T, typename... Args>
  static constexpr bool in_place_noexcept_v =
    std::is_nothrow_constructible_v<std::decay_t<T>, Args...> &&
    capacity != dynamic;

private:

  // Functionality!
  // --------------

  // The driver function for the currently stored object. Whether this
  // is null is the canonical way to know whether an instance has a
  // value.
  //
  // 空指针表示空容器，内嵌缓冲即使有地址也未必有对象。
  func_t func = nullptr;

  // Construct an object within ourselves. As you can see we give the
  // weak exception safety guarantee.
  //
  // 在空槽中直接构造目标对象，成功后返回对它的借用引用。
  template<typename T, typename ...Args>
  std::decay_t<T>& construct(Args&& ...args) {
    // 实际类型去掉引用和顶层限定，析构和取值都依此类型进行。
    using Td = std::decay_t<T>;
    // 定长缓冲装不下时在编译期拒绝，动态实现按需申请。
    static_assert(capacity == dynamic || sizeof(Td) <= capacity,
		  "Supplied type is too large for this specialization.");
    try {
      // 先登记析构入口，因此分配或构造抛出时此标记也已非空。
      func = &op_func<Td>;
      // 在取得的字节区原位构造，避免先生成需要移动的临时对象。
      return *new (reinterpret_cast<Td*>(alloc_storage(sizeof(Td))))
	Td(std::forward<Args>(args)...);
    } catch (...) {
      // 此处会按非空标记尝试析构，异常路径上对象可能尚未构造完成。
      reset();
      // 清理若能返回，继续传播原异常，之前被替换的值不会恢复。
      throw;
    }
  }

protected:

  // We hold the storage, even if the superclass class manipulates it,
  // so that its default initialization comes soon enough for us to
  // use it in our constructors.
  //
  // 存储作为基类成员先于构造函数体初始化，供继承来的构造函数直接使用。
  storage_t storage;

public:

  // 默认只准备空槽，不构造任何被擦除的值。
  base() noexcept = default;
  // 基类析构时仍能访问存储成员，先结束其中对象的生命周期。
  ~base() noexcept {
    reset();
  }

protected:
  // Since some of our derived classes /can/ be copied or moved.
  //
  // 复制操作入口后按存储策略复制句柄，不调用实际对象的复制构造函数。
  base(const base& rhs) noexcept : func(rhs.func) {
    // 共享指针可复制，副本指向同一块字节区。
    if constexpr (std::is_copy_assignable_v<storage_t>) {
      storage = rhs.storage;
    }
  }
  // 复制赋值先清空目标，自赋值时源也会同步变空。
  base& operator =(const base& rhs) noexcept {
    reset();
    // 把源的类型操作入口与下面复制的存储配对。
    func = rhs.func;
    // 只有存储支持复制赋值时才执行句柄赋值。
    if constexpr (std::is_copy_assignable_v<storage_t>) {
      storage = rhs.storage;
    }
    return *this;
  }

  // 移动容器时转交操作入口和存储，无须移动其中的具体对象。
  base(base&& rhs) noexcept : func(std::move(rhs.func)) {
    // 可移动的堆存储直接转交指针，实际对象地址保持不变。
    if constexpr (std::is_move_assignable_v<storage_t>) {
      storage = std::move(rhs.storage);
    }
    // 源不再负责析构已移交的值。
    rhs.func = nullptr;
  }
  // 移动赋值先释放目标原有的值，再接手源的内容。
  base& operator =(base&& rhs) noexcept {
    reset();
    func = rhs.func;
    // 存储句柄与上面的类型入口必须来自同一个源。
    if constexpr (std::is_move_assignable_v<storage_t>) {
      storage = std::move(rhs.storage);
    }
    // 清除源标记，使其随后析构时跳过对象销毁。
    rhs.func = nullptr;
    return *this;
  }

public:

  // Value construct/assign
  // ----------------------
  //
  // 普通值构造保留实参的值类别，由目标类型决定复制还是移动。
  template<typename T,
	   typename = value_condition_t<T>>
  base(T&& t) noexcept(value_noexcept_v<T>) {
    construct<T>(std::forward<T>(t));
  }

  // On exception, *this is set to empty.
  //
  // 用普通值替换内容时先销毁旧值，实参不能依赖即将释放的对象。
  template<typename T,
           typename = value_condition_t<T>>
  base& operator =(T&& t) noexcept(value_noexcept_v<T>) {
    reset();
    // 在清空后的槽内重新构造，失败时没有旧值可回退。
    construct<T>(std::forward<T>(t));
    return *this;
  }

  // In-place construct/assign
  // -------------------------
  //
  // I really hate the way the C++ standard library treats references
  // as if they were stepchildren in a Charles Dickens novel. I am
  // quite upset that std::optional lacks a specialization for
  // references. There's no legitimate reason for it. The whole
  // 're-seat or refuse' debate is simply a canard. The optional is
  // effectively a container, so of course it can be emptied or
  // reassigned. No, pointers are not an acceptable substitute. A
  // pointer gives an address in memory which may be null and which
  // may represent an object or may a location in which an object is
  // to be created. An optional reference, on the other hand, is a
  // reference to an initialized, live object or /empty/. This is an
  // obvious difference that should be communicable to any programmer
  // reading the code through the type system.
  //
  // `std::any`, even in the case of in-place construction,
  // only stores the decayed type. I suspect this was to get around
  // the question of whether, for a std::any holding a T&,
  // std::any_cast<T> should return a copy or throw
  // std::bad_any_cast.
  //
  // I think the appropriate response in that case would be to make a
  // copy if the type supports it and fail otherwise. Once a concrete
  // type is known the problem solves itself.
  //
  // If one were inclined, one could easily load the driver function
  // with a heavy subset of the type traits (those that depend only on
  // the type in question) and simply /ask/ whether it's a reference.
  //
  // At the moment, I'm maintaining compatibility with the standard
  // library except for copy/move semantics.
  //
  // 标签指定实际类型，剩余实参直接交给该类型的构造函数。
  template<typename T,
           typename... Args,
           typename = in_place_condition_t<T, Args...>>
  base(std::in_place_type_t<T>,
       Args&& ...args) noexcept(in_place_noexcept_v<T, Args...>) {
    construct<T>(std::forward<Args>(args)...);
  }

  // On exception, *this is set to empty.
  //
  // 此重载的参与条件只检查无参构造，实际构造仍转发全部实参。
  template<typename T,
           typename... Args,
           typename = in_place_condition_t<T>>
  std::decay_t<T>& emplace(Args&& ...args) noexcept(in_place_noexcept_v<
						    T, Args...>) {
    // 先使旧引用失效，再把新对象的引用返回给调用者。
    reset();
    return construct<T>(std::forward<Args>(args)...);
  }

  // 列表单独参与类型推导，作为目标构造函数的首个参数。
  template<typename T,
           typename U,
           typename... Args,
           typename = in_place_condition_t<T, std::initializer_list<U>,
					   Args...>>
  base(std::in_place_type_t<T>,
       std::initializer_list<U> i,
       Args&& ...args) noexcept(in_place_noexcept_v<T, std::initializer_list<U>,
				Args...>) {
    construct<T>(i, std::forward<Args>(args)...);
  }

  // On exception, *this is set to empty.
  //
  // 用初始化列表替换已有内容，返回值仍借用容器的存储。
  template<typename T,
           typename U,
           typename... Args,
           typename = in_place_condition_t<T, std::initializer_list<U>,
					   Args...>>
  std::decay_t<T>& emplace(std::initializer_list<U> i,
                           Args&& ...args) noexcept(in_place_noexcept_v<T,
						    std::initializer_list<U>,
						    Args...>) {
    // 旧对象先销毁，转发的附加参数随后才会被使用。
    reset();
    return construct<T>(i,std::forward<Args>(args)...);
  }

  // Empty ourselves, using the subclass to free any storage.
  //
  // 清空分为析构对象和归还存储两步，先释放字节区会使析构地址失效。
  void reset() noexcept {
    // 只看本容器的操作入口，这里没有检查共享数组的引用数。
    if (has_value()) {
      // 这里按实际类型析构，例如 watch 失败时释放一份通知器共享引用。
      func(op::destroy, ptr());
      // 取消类型登记，重复清空同一容器时不会再次调用该入口。
      func = nullptr;
    }
    // 即使已为空也调用存储层，要求它能重复接受释放请求。
    free_storage();
  }

  // 交换时必须同时交换操作入口和字节区，防止按错误类型解释对象。
  template<typename U = storage_t,
	   typename = std::enable_if<std::is_swappable_v<storage_t>>>
  void swap(base& rhs) {
    using std::swap;
    swap(func, rhs.func);
    swap(storage, rhs.storage);
  }

  // All other functions should use this function to test emptiness
  // rather than examining `func` directly.
  //
  // 容器被移动或清空后返回假，仅移动内部值则不清除标记。
  bool has_value() const noexcept {
    return !!func;
  }

  // Returns the type of the value stored, if any.
  //
  // 允许调用方在不取出对象的情况下核对运行时类型。
  const std::type_info& type() const noexcept {
    // 非空时由登记的具体类型写回类型信息指针。
    if (has_value()) {
      const std::type_info* t;
      func(op::type, reinterpret_cast<void*>(&t));
      return *t;
    } else {
      // 空槽用 void 表示，避免调用空函数指针。
      return typeid(void);
    }
  }

  // 只向统一的转换辅助函数开放私有类型入口和底层地址。
  template<typename T, typename U, typename V>
  friend inline void* cast_helper(const base<U, V>& b) noexcept;
};

// Function used by all `any_cast` functions
//
// Returns a void* to the contents if they exist and match the
// requested type, otherwise `nullptr`.
//
// 所有转换共用这一检查，只有匹配时才借出对象地址。
template<typename T, typename U, typename V>
inline void* cast_helper(const base<U, V>& b) noexcept {
  // 先比较特化函数地址，地址不同时再用运行时类型信息确认。
  if (b.func && ((&op_func<T> == b.func) ||
		 (b.type() == typeid(T)))) {
    return b.ptr();
  } else {
    // 空槽或类型不符都返回空指针，由外层重载决定是否抛异常。
    return nullptr;
  }
}
}

// `any_cast`
// ==========
//
// Just the usual gamut of `any_cast` overloads. These get a bit
// repetitive and it would be nice to think of a way to collapse them
// down a bit.
//

// The pointer pair!
//
// 指针形式可探测类型，容器指针为空时直接返回空指针。
template<typename T, typename U, typename V>
inline T* any_cast(_any::base<U, V>* a) noexcept {
  if (a) {
    // 按存入时的衰变类型核对，再恢复调用方请求的指针类型。
    return static_cast<T*>(_any::cast_helper<std::decay_t<T>>(*a));
  }
  return nullptr;
}

// 只读容器仅借出只读指针，清空容器后该借用不再有效。
template<typename T, typename U, typename V>
inline const T* any_cast(const _any::base<U, V>* a) noexcept {
  // 先判空再解引用，类型不匹配也不会抛出异常。
  if (a) {
    return static_cast<T*>(_any::cast_helper<std::decay_t<T>>(*a));
  }
  return nullptr;
}

// While we disallow copying the immobile any itself, we can allow
// anything with an extracted value that the type supports.
//
// 左值可按引用借用或按值复制，watch 注册时按引用取得通知器的共享指针。
template<typename T, typename U, typename V>
inline T any_cast(_any::base<U, V>& a) {
  // 按值取出需要可复制，借用引用则无需复制对象。
  static_assert(std::is_reference_v<T> ||
                std::is_copy_constructible_v<T>,
                "The supplied type must be either a reference or "
                "copy constructible.");
  // 先用指针重载核对类型，避免直接解释未匹配的字节区。
  auto p = any_cast<std::decay_t<T>>(&a);
  // 匹配成功后按请求的类型决定返回引用还是构造副本。
  if (p) {
    return static_cast<T>(*p);
  }
  // 通知查询路径会捕获此异常并向完成回调报告监听类型不符。
  throw std::bad_any_cast();
}

// 从只读左值取值时，引用须能绑定到只读对象。
template<typename T, typename U, typename V>
inline T any_cast(const _any::base<U, V>& a) {
  static_assert(std::is_reference_v<T> ||
                std::is_copy_constructible_v<T>,
                "The supplied type must be either a reference or "
                "copy constructible.");
  // 在只读指针上检查匹配结果，成功后才执行转换。
  auto p = any_cast<std::decay_t<T>>(&a);
  if (p) {
    return static_cast<T>(*p);
  }
  // 空容器也走类型转换异常路径。
  throw std::bad_any_cast();
}

// 从右值容器按值取出时优先移动，容器本身仍登记着原类型。
template<typename T, typename U, typename V>
inline std::enable_if_t<(std::is_move_constructible_v<T> ||
			 std::is_copy_constructible_v<T>) &&
			!std::is_rvalue_reference_v<T>, T>
any_cast(_any::base<U, V>&& a) {
  auto p = any_cast<std::decay_t<T>>(&a);
  // 成功后源对象仍由容器析构，移动其内容不会自动清空容器。
  if (p) {
    return std::move((*p));
  }
  // 没有可移动的匹配对象时抛出转换异常。
  throw std::bad_any_cast();
}

// 请求右值引用时直接绑定内部对象，不延长容器的生命周期。
template<typename T, typename U, typename V>
inline std::enable_if_t<std::is_rvalue_reference_v<T>, T>
any_cast(_any::base<U, V>&& a) {
  auto p = any_cast<std::decay_t<T>>(&a);
  // 类型相符才允许把现有对象转换为右值引用。
  if (p) {
    return static_cast<T>(*p);
  }
  // 绑定失败不能返回空引用，改为抛出异常。
  throw std::bad_any_cast();
}

 // 默认以不小于容量的最小二次幂对齐，容量和对齐量均以字节计。
 template<std::size_t S, std::size_t Alignment = std::bit_ceil(S)>
 struct alignas(Alignment) aligned_storage {
   // 数组只提供原始空间，具体对象由基类原位构造。
   std::byte data[S];
 };

// `immobile_any`
// ==============
//
// Sometimes, uncopyable objects exist and I want to do things with
// them. The C++ standard library is really quite keen on insisting
// things be copyable before it deigns to work. I find this annoying.
//
// Also, the allocator, while useful, is really not considerate of
// other people's time. Every time we go to visit it, it takes us
// quite an awfully long time to get away again. As such, I've been
// trying to avoid its company whenever it is convenient and seemly.
//
// We accept any type that will fit in the declared capacity. You may
// store types with throwing destructors, but terminate will be
// invoked when they throw.
//
// CephContext 在关联对象表中直接构造单例，持有表锁时查找或插入。
template<std::size_t S>
class immobile_any : public _any::base<immobile_any<S>, aligned_storage<S>> {
  // 基类通过友元访问固定存储接口，锁由外部的关联对象表管理。
  using base = _any::base<immobile_any<S>, aligned_storage<S>>;
  friend base;

  // 引入基类已初始化的字节区，派生类无需再保存指针。
  using _any::base<immobile_any<S>, aligned_storage<S>>::storage;

  // Superclass requirements!
  // ------------------------
  //
  // Simple as anything. We have a buffer of fixed size and return the
  // pointer to it when asked.
  //
  // 限制实际对象的字节数，不把对齐填充计入可用容量。
  static constexpr std::size_t capacity = S;
  // 原始地址始终可取，是否已有对象由基类另行判断。
  void* ptr() const noexcept {
    return const_cast<void*>(static_cast<const void*>(&storage));
  }
  // 容量已在构造前静态检查，直接复用内嵌地址。
  void* alloc_storage(std::size_t) noexcept {
    return ptr();
  }
  // 析构对象后字节区仍属容器，下次构造可复用。
  void free_storage() noexcept {}

  // 拒绝动态容量标记，防止绕过定长检查。
  static_assert(capacity != _any::dynamic,
		"That is not a valid size for an immobile_any.");

public:

  // 默认留空，直到指定要构造的单例类型。
  immobile_any() noexcept = default;

  // 禁止按字节复制可能含锁或其他不可复制成员的对象。
  immobile_any(const immobile_any&) = delete;
  immobile_any& operator =(const immobile_any&) = delete;
  // 禁止移动容器，避免隐式搬迁内部对象。
  immobile_any(immobile_any&&) = delete;
  immobile_any& operator =(immobile_any&&) = delete;

  // 继承按值和原位构造入口，仍允许用新的具体值替换内容。
  using base::base;
  using base::operator =;

  // 固定地址的对象也不能通过交换缓冲迁移。
  void swap(immobile_any&) = delete;
};

// 直接构造返回值，依靠复制消除支持不可移动的容器。
template<typename T, std::size_t S, typename... Args>
inline immobile_any<S> make_immobile_any(Args&& ...args) {
  return immobile_any<S>(std::in_place_type<T>, std::forward<Args>(args)...);
}

// 列表形式同样在最终返回对象的内嵌区构造。
template<typename T, std::size_t S, typename U, typename... Args>
inline immobile_any<S> make_immobile_any(std::initializer_list<U> i, Args&& ...args) {
  return immobile_any<S>(std::in_place_type<T>, i, std::forward<Args>(args)...);
}

// `unique_any`
// ============
//
// Oh dear. Now we're getting back into allocation. You don't think
// the allocator noticed all those mean things we said about it, do
// you?
//
// Well. Okay, allocator. Sometimes when it's the middle of the night
// and you're writing template code you say things you don't exactly
// mean. If it weren't for you, we wouldn't have any memory to run all
// our programs in at all. Really, I'm just being considerate of
// *your* needs, trying to avoid having to run to you every time we
// instantiate a type, making a few that can be self-sufficient…uh…
//
// **Anyway**, this is movable but not copyable, as you should expect
// from anything with ‘unique’ in the name.
//
// Objecter 的长期操作用它独占一块存储，内部值本身可以是共享指针。
class unique_any : public _any::base<unique_any, std::unique_ptr<std::byte[]>> {
  // 基类持有数组所有权，移动句柄不会移动其中的通知器指针对象。
  using base = _any::base<unique_any, std::unique_ptr<std::byte[]>>;
  friend base;

  // 通过基类的唯一所有者访问堆存储。
  using base::storage;

  // Superclass requirements
  // -----------------------
  //
  // Our storage is a single chunk of RAM owned by a
  // `std::unique_ptr`.
  //
  // 按具体类型的大小分配，无固定字节上限。
  static constexpr std::size_t capacity = _any::dynamic;
  // 取出数组首地址供类型转换使用，不转交所有权。
  void* ptr() const noexcept {
    return static_cast<void*>(storage.get());
    return nullptr;
  }

  // 为原位构造申请恰好 z 字节，交给数组智能指针管理。
  void* alloc_storage(const std::size_t z) {
    storage.reset(new std::byte[z]);
    return ptr();
  }

  // 基类析构完存放的值后，再由数组删除器归还字节区。
  void free_storage() noexcept {
    storage.reset();
  }

public:

  // 默认不分配数组，销毁时由基类统一清空。
  unique_any() noexcept = default;
  ~unique_any() noexcept = default;

  // 禁止复制，避免出现两个独占同一数组的容器。
  unique_any(const unique_any&) = delete;
  unique_any& operator =(const unique_any&) = delete;

  // We can rely on the behavior of `unique_ptr` and the base class to
  // give us a default move constructor that does the right thing.
  //
  // 默认移动沿用基类的移交和源标记清除逻辑。
  unique_any(unique_any&& rhs) noexcept = default;
  unique_any& operator =(unique_any&& rhs) = default;

  // 开放具体值的构造与替换，不放开容器复制。
  using base::base;
  using base::operator =;
};

// 连同类型入口交换独占句柄，内部对象无须支持交换。
inline void swap(unique_any& lhs, unique_any& rhs) noexcept {
  lhs.swap(rhs);
}

// 在新分配的数组中直接构造目标类型。
template<typename T, typename... Args>
inline unique_any make_unique_any(Args&& ...args) {
  return unique_any(std::in_place_type<T>, std::forward<Args>(args)...);
}

// 把列表及附加参数一起交给目标类型，返回独占容器。
template<typename T, typename U, typename... Args>
inline unique_any make_unique_any(std::initializer_list<U> i, Args&& ...args) {
  return unique_any(std::in_place_type<T>, i, std::forward<Args>(args)...);
}

// `shared_any`
// ============
//
// Once more with feeling!
//
// This is both copyable *and* movable. In case you need that sort of
// thing. It seemed a reasonable completion.
//
// 副本共享字节数组，但各自保存析构入口，不能据此推断对象只析构一次。
class shared_any : public _any::base<shared_any, boost::shared_ptr<std::byte[]>> {
  // 数组引用计数管理的是存储寿命，基类另行管理放入的对象。
  using base = _any::base<shared_any, boost::shared_ptr<std::byte[]>>;
  friend base;

  // 所有副本通过各自的共享句柄访问同一地址。
  using base::storage;

  // Superclass requirements
  // -----------------------
  //
  // Our storage is a single chunk of RAM allocated from the
  // heap. This time it's owned by a `boost::shared_ptr` so we can use
  // `boost::make_shared_noinit`. (This lets us get the optimization
  // that allocates array and control block in one without wasting
  // time on `memset`.)
  //
  // 动态容量允许按每次构造的目标类型决定数组长度。
  static constexpr std::size_t capacity = _any::dynamic;
  // 只借出数组地址，取址不会增加引用数。
  void* ptr() const noexcept {
    return static_cast<void*>(storage.get());
  }

  // 申请 n 字节且跳过逐字节初始化，随后由目标构造函数写入。
  void* alloc_storage(std::size_t n) {
    storage = boost::make_shared_noinit<std::byte[]>(n);
    return ptr();
  }

  // 放弃本份数组引用，其他副本仍可持有底层内存。
  void free_storage() noexcept {
    storage.reset();
  }

public:

  // 默认没有共享数组，析构仍沿用基类的清空顺序。
  shared_any() noexcept = default;
  ~shared_any() noexcept = default;

  // 默认复制共享数组和类型入口，不会为副本另建实际对象。
  shared_any(const shared_any& rhs) noexcept = default;
  shared_any& operator =(const shared_any&) noexcept = default;

  // 默认移动转交本份引用并让源容器变空。
  shared_any(shared_any&& rhs) noexcept = default;
  shared_any& operator =(shared_any&& rhs) noexcept = default;

  // 沿用基类构造和替换入口，替换前会执行本容器的清空操作。
  using base::base;
  using base::operator =;
};

// 交换各自持有的共享句柄和匹配的类型入口。
inline void swap(shared_any& lhs, shared_any& rhs) noexcept {
  lhs.swap(rhs);
}

// 直接在共享数组中构造目标值，返回第一个持有该数组的容器。
template<typename T, typename... Args>
inline shared_any make_shared_any(Args&& ...args) {
  return shared_any(std::in_place_type<T>, std::forward<Args>(args)...);
}

// 列表重载把元素列表放在其他构造参数之前。
template<typename T, typename U, typename... Args>
inline shared_any make_shared_any(std::initializer_list<U> i, Args&& ...args) {
  return shared_any(std::in_place_type<T>, i, std::forward<Args>(args)...);
}
}

#endif // INCLUDE_STATIC_ANY
