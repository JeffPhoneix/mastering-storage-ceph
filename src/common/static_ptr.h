// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2017 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include <bit>
#include <cstddef>
#include <utility>
#include <type_traits>

namespace ceph {
// `static_ptr`
// ===========
//
// It would be really nice if polymorphism didn't require a bunch of
// mucking about with the heap. So let's build something where we
// don't have to do that.
//
namespace _mem {

// This, an operator function, is one of the canonical ways to do type
// erasure in C++ so long as all operations can be done with subsets
// of the same arguments (which is not true for function type erasure)
// it's a pretty good one.
// 用同一组操作码管理类型已擦除的内联对象。
enum class op {
  move, destroy, size
};
// 为实际存入的类型生成操作函数，后续无需通过基类推断大小或析构方式。
template<typename T>
static std::size_t op_fun(op oper, void* p1, void* p2)
{
  // 第一个地址指向现有对象，第二个地址仅在移动时作为目标。
  auto me = static_cast<T*>(p1);

  switch (oper) {
  // 在目标存储中移动构造，源对象仍需由原持有者析构。
  case op::move:
    new (p2) T(std::move(*me));
    break;

  // 只结束具体对象的生命周期，内联存储随外层对象归还。
  case op::destroy:
    me->~T();
    break;

  // 缩小容量时按实际类型字节数判断能否容纳。
  case op::size:
    return sizeof(T);
  }
  // 移动和析构没有大小结果。
  return 0;
}
}
// The thing itself!
//
// The default value for Size may be wrong in almost all cases. You
// can change it to your heart's content. The upside is that you'll
// just get a compile error and you can bump it up.
//
// I *recommend* having a size constant in header files (or perhaps a
// using declaration, e.g.
// ```
// using StaticFoo = static_ptr<Foo, sizeof(Blah)>`
// ```
// in some header file that can be used multiple places) so that when
// you create a new derived class with a larger size, you only have to
// change it in one place.
//
// 按基类访问本地存储中的具体对象，容量以字节指定。
template<typename Base, std::size_t Size = sizeof(Base)>
class static_ptr {
  // 不同容量或基类的实例在移动时需要读取彼此的存储和操作入口。
  template<typename U, std::size_t S>
  friend class static_ptr;

  // Refuse to be set to anything with whose type we are
  // incompatible. Also never try to eat anything bigger than you are.
  //
  // 在实例化时约束类型关系、容量及常量限定。
  template<typename T, std::size_t S>
  constexpr static int create_ward() noexcept {
    // 非空类型的基类要求待存类型属于其继承体系。
    static_assert(std::is_void_v<Base> ||
                  std::is_base_of_v<Base, std::decay_t<T>>,
                  "Value to store must be a derivative of the base.");
    // 跨实例移动时这里比较源容量，原地构造时比较具体对象大小。
    static_assert(S <= Size, "Value too large.");
    // 对非空且带常量限定的基类，要求传入类型也带常量限定。
    static_assert(std::is_void_v<Base> || !std::is_const<Base>{} ||
                  std::is_const_v<T>,
                  "Cannot assign const pointer to non-const pointer.");
    return 0;
  }
  // Here we can store anything that has the same signature, which is
  // relevant to the multiple-versions for move/copy support that I
  // mentioned above.
  //
  // 空指针表示未登记对象，非空时指向实际类型的操作函数。
  size_t (*operate)(_mem::op, void*, void*);

  // This is mutable so that get and the dereference operators can be
  // const. Since we're modeling a pointer, we should preserve the
  // difference in semantics between a pointer-to-const and a const
  // pointer.
  //
  // 将标称容量向上取到二的幂，用作存储结构的对齐要求。
  static constexpr std::size_t Alignment = std::bit_ceil(Size);
  // 允许通过常量持有者访问可变对象，实际可写性由基类限定。
  mutable struct alignas(Alignment) {
    // 数组长度取基类大小，外层结构的对齐还会影响整体占用。
    unsigned char data[sizeof(Base)];
  } buf;

public:
  // 对外暴露基类类型，具体类型由操作函数保留。
  using element_type = Base;
  // 借出的基类指针不拥有缓冲区。
  using pointer = Base*;

  // Empty
  // 空构造不在缓冲区启动对象生命周期。
  static_ptr() noexcept : operate(nullptr) {}
  // 以空指针初始化时同样没有析构责任。
  static_ptr(std::nullptr_t) noexcept : operate(nullptr) {}
  // 赋空需要先销毁当前内联对象。
  static_ptr& operator =(std::nullptr_t) noexcept {
    reset();
    return *this;
  }
  // 持有者离开作用域时通过实际类型完成清理。
  ~static_ptr() noexcept {
    reset();
  }

  // Since other pointer-ish types have it
  // 释放当前对象后可复用同一块内联空间。
  void reset() noexcept {
    // 空状态允许重复重置。
    if (operate) {
      // 调用具体析构函数后再清除操作入口，避免二次析构。
      operate(_mem::op::destroy, &buf, nullptr);
      operate = nullptr;
    }
  }

  // Set from another static pointer.
  //
  // Since the templated versions don't count for overriding the defaults
  // 同类型移动复制操作入口，在自己的缓冲区中构造新实例。
  static_ptr(static_ptr&& rhs)
    noexcept(std::is_nothrow_move_constructible_v<Base>) : operate(rhs.operate) {
    // 源为空时跳过构造，有值时源仍保留移动后的对象。
    if (operate) {
      operate(_mem::op::move, &rhs.buf, &buf);
    }
  }

  // 跨类型移动沿用源的实际类型操作，避免按基类截断。
  template<typename U, std::size_t S>
  static_ptr(static_ptr<U, S>&& rhs)
    noexcept(std::is_nothrow_move_constructible_v<U>) : operate(rhs.operate) {
    // 在编译期检查源类型和整块源容量。
    create_ward<U, S>();
    // 只有有效的源操作入口才可启动目标对象的生命周期。
    if (operate) {
      operate(_mem::op::move, &rhs.buf, &buf);
    }
  }

  // 移动赋值先清空目标，再根据源是否有值决定是否重建。
  static_ptr& operator =(static_ptr&& rhs)
    noexcept(std::is_nothrow_move_constructible_v<Base>) {
    // 此处没有先排除自移动，同一实例赋给自身会被清空。
    reset();
    // 源非空时先记录操作入口，再调用实际类型的移动构造。
    if (rhs) {
      operate = rhs.operate;
      operate(_mem::op::move, &rhs.buf, &buf);
    }
    return *this;
  }

  // 跨类型赋值要求目标容纳源声明的全部容量。
  template<typename U, std::size_t S>
  static_ptr& operator =(static_ptr<U, S>&& rhs)
    noexcept(std::is_nothrow_move_constructible_v<U>) {
    // 先实例化类型约束，再执行运行期替换。
    create_ward<U, S>();
    // 销毁旧对象后原有借用指针不再可依赖。
    reset();
    // 源为空则目标保持重置状态。
    if (rhs) {
      operate = rhs.operate;
      // 在目标内部重建具体对象，源仍负责自身的析构。
      operate(_mem::op::move, &rhs.buf, &buf);
    }
    return *this;
  }


  // 判空依据操作入口，与缓冲区残留字节无关。
  bool operator ==(std::nullptr_t) const {
    return !operate;
  }

  // In-place construction!
  //
  // This is basically what you want, and I didn't include value
  // construction because in-place construction renders it
  // unnecessary. Also it doesn't fit the pointer idiom as well.
  //
  // 按显式指定的类型在持有者内部直接构造。
  template<typename T, typename... Args>
  static_ptr(std::in_place_type_t<T>, Args&& ...args)
    noexcept(std::is_nothrow_constructible_v<T, Args...>)
    : operate(&_mem::op_fun<T>){
    // 检查具体类型是否满足基类对复制和移动的不抛异常承诺。
    static_assert((!std::is_nothrow_copy_constructible_v<Base> ||
		   std::is_nothrow_copy_constructible_v<T>) &&
		  (!std::is_nothrow_move_constructible_v<Base> ||
		   std::is_nothrow_move_constructible_v<T>),
		  "If declared type of static_ptr is nothrow "
		  "move/copy constructible, then any "
		  "type assigned to it must be as well. "
		  "You can use reinterpret_pointer_cast "
		  "to get around this limit, but don't "
		  "come crying to me when the C++ "
		  "runtime calls terminate().");
    // 此处用具体类型的实际字节数核对容量。
    create_ward<T, sizeof(T)>();
    // 将参数原样转发到内联位置，避免额外分配对象本体。
    new (&buf) T(std::forward<Args>(args)...);
  }

  // I occasionally get tempted to make an overload of the assignment
  // operator that takes a tuple as its right-hand side to provide
  // arguments.
  //
  // 替换已有对象，例如由网关按对象布局选择不同的校验器。
  template<typename T, typename... Args>
  void emplace(Args&& ...args)
    noexcept(std::is_nothrow_constructible_v<T, Args...>) {
    // 在编译期拒绝类型不匹配或容量不足的替换。
    create_ward<T, sizeof(T)>();
    // 先结束旧对象生命周期，构造失败时没有旧值可恢复。
    reset();
    // 操作入口先于构造写入，此处没有异常回滚步骤。
    operate = &_mem::op_fun<T>;
    // 在刚腾出的存储中直接构造新类型。
    new (&buf) T(std::forward<Args>(args)...);
  }

  // Access!
  // 从缓冲区起址取得基类指针，此处不会计算多重继承的基类偏移。
  Base* get() const noexcept {
    return operate ? reinterpret_cast<Base*>(&buf) : nullptr;
  }
  // 非空类型才提供成员访问，调用方需先确认对象存在。
  template<typename U = Base>
  std::enable_if_t<!std::is_void_v<U>, Base*> operator->() const noexcept {
    return get();
  }
  // 直接解引用借用指针，空持有者没有可访问的对象。
  template<typename U = Base>
  std::enable_if_t<!std::is_void_v<U>, Base&> operator *() const noexcept {
    return *get();
  }
  // 只检查是否登记了具体操作，移动后源端仍可能为真。
  operator bool() const noexcept {
    return !!operate;
  }

  // Big wall of friendship
  //
  // 授权静态转换访问源缓冲区和目标操作入口。
  template<typename U, std::size_t Z, typename T, std::size_t S>
  friend static_ptr<U, Z> static_pointer_cast(const static_ptr<T, S>& p);
  template<typename U, std::size_t Z, typename T, std::size_t S>
  friend static_ptr<U, Z> static_pointer_cast(static_ptr<T, S>&& p);

  // 动态转换需在类型检查通过后移动实际对象。
  template<typename U, std::size_t Z, typename T, std::size_t S>
  friend static_ptr<U, Z> dynamic_pointer_cast(const static_ptr<T, S>& p);
  template<typename U, std::size_t Z, typename T, std::size_t S>
  friend static_ptr<U, Z> dynamic_pointer_cast(static_ptr<T, S>&& p);

  // 限定符转换也需要保留具体类型的析构入口。
  template<typename U, std::size_t Z, typename T, std::size_t S>
  friend static_ptr<U, Z> const_pointer_cast(const static_ptr<T, S>& p);
  template<typename U, std::size_t Z, typename T, std::size_t S>
  friend static_ptr<U, Z> const_pointer_cast(static_ptr<T, S>&& p);

  // 重新解释类型的转换可直接访问原始存储。
  template<typename U, std::size_t Z, typename T, std::size_t S>
  friend static_ptr<U, Z> reinterpret_pointer_cast(const static_ptr<T, S>& p);
  template<typename U, std::size_t Z, typename T, std::size_t S>
  friend static_ptr<U, Z> reinterpret_pointer_cast(static_ptr<T, S>&& p);

  // 调整容量时允许通过私有操作入口查询实际对象大小。
  template<typename U, std::size_t Z, typename T, std::size_t S>
  friend static_ptr<U, Z> resize_pointer_cast(const static_ptr<T, S>& p);
  template<typename U, std::size_t Z, typename T, std::size_t S>
  friend static_ptr<U, Z> resize_pointer_cast(static_ptr<T, S>&& p);
};

// These are all modeled after the same ones for shared pointer.
//
// Also I'm annoyed that the standard library doesn't have
// *_pointer_cast overloads for a move-only unique pointer. It's a
// nice idiom. Having to release and reconstruct is obnoxious.
//
// 静态转换以目标基类访问移动后的对象，不做运行时类型验证。
template<typename U, std::size_t Z, typename T, std::size_t S>
static_ptr<U, Z> static_pointer_cast(static_ptr<T, S>&& p) {
  // 即使实际对象较小，目标也必须容纳源的标称容量。
  static_assert(Z >= S,
                "Value too large.");
  static_ptr<U, Z> r;
  // 空源返回空结果，转换得到的指针仅用作条件。
  if (static_cast<U*>(p.get())) {
    // 沿用实际类型移动，成功后为结果登记同一个析构入口。
    p.operate(_mem::op::move, &p.buf, &r.buf);
    r.operate = p.operate;
  }
  return r;
}

// Here the conditional is actually important and ensures we have the
// same behavior as dynamic_cast.
//
// 动态转换失败时返回空持有者，源对象未被移动。
template<typename U, std::size_t Z, typename T, std::size_t S>
static_ptr<U, Z> dynamic_pointer_cast(static_ptr<T, S>&& p) {
  // 动态类型判断前仍须通过编译期容量检查。
  static_assert(Z >= S,
                "Value too large.");
  static_ptr<U, Z> r;
  // 只有运行时转换得到非空指针才启动移动。
  if (dynamic_cast<U*>(p.get())) {
    p.operate(_mem::op::move, &p.buf, &r.buf);
    // 目标接管新对象的清理责任，源保留自己的操作入口。
    r.operate = p.operate;
  }
  return r;
}

// 改变访问类型的常量限定，移动仍按原具体类型执行。
template<typename U, std::size_t Z, typename T, std::size_t S>
static_ptr<U, Z> const_pointer_cast(static_ptr<T, S>&& p) {
  // 限定符变化不允许缩小声明容量。
  static_assert(Z >= S,
                "Value too large.");
  static_ptr<U, Z> r;
  // 空源不执行移动，结果维持默认空状态。
  if (const_cast<U*>(p.get())) {
    p.operate(_mem::op::move, &p.buf, &r.buf);
    // 复制操作入口使新对象按原类型销毁。
    r.operate = p.operate;
  }
  return r;
}

// I'm not sure if anyone will ever use this. I can imagine situations
// where they might. It works, though!
//
// 重新解释访问类型时由调用方保证布局兼容且源非空。
template<typename U, std::size_t Z, typename T, std::size_t S>
static_ptr<U, Z> reinterpret_pointer_cast(static_ptr<T, S>&& p) {
  // 这里只约束标称容量，不验证继承关系。
  static_assert(Z >= S,
                "Value too large.");
  static_ptr<U, Z> r;
  // 直接调用源操作函数，空源没有可调用的入口。
  p.operate(_mem::op::move, &p.buf, &r.buf);
  // 保留原类型的清理方式。
  r.operate = p.operate;
  return r;
}

// This is the only way to move from a bigger static pointer into a
// smaller static pointer. The size of the total data stored in the
// pointer is checked at runtime and if the destination size is large
// enough, we copy it over.
//
// I follow cast semantics. Since this is a pointer-like type, it
// returns a null value rather than throwing.
// 按实际对象尺寸尝试调整内联容量，要求源已持有对象。
template<typename U, std::size_t Z, typename T, std::size_t S>
static_ptr<U, Z> resize_pointer_cast(static_ptr<T, S>&& p) {
  // 此转换只改变容量，不能同时改变基类。
  static_assert(std::is_same_v<U, T>,
                "resize_pointer_cast only changes size, not type.");
  static_ptr<U, Z> r;
  // 实际类型放不下时保留空结果，源对象未动。
  if (Z >= p.operate(_mem::op::size, &p.buf, nullptr)) {
    // 容量足够才移动构造并登记实际类型的操作函数。
    p.operate(_mem::op::move, &p.buf, &r.buf);
    r.operate = p.operate;
  }
  return r;
}

// Since `make_unique` and `make_shared` exist, we should follow their
// lead.
//
// 工厂默认按具体类型大小选择容量，并以指定基类暴露对象。
template<typename Base, typename Derived = Base,
         std::size_t Size = sizeof(Derived), typename... Args>
static_ptr<Base, Size> make_static(Args&& ...args) {
  // 转发参数给原地构造入口，避免先构造独立的派生类临时值。
  return { std::in_place_type<Derived>, std::forward<Args>(args)... };
}
}
