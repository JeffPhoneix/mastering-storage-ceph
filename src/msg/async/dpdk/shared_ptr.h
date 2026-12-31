// -*- mode:C++; tab-width:8; c-basic-offset:4; indent-tabs-mode:nil -*-
/*
 * This file is open source software, licensed to you under the terms
 * of the Apache License, Version 2.0 (the "License").  See the NOTICE file
 * distributed with this work for additional information regarding copyright
 * ownership.  You may not use this file except in compliance with the License.
 *
 * You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
/*
 * Copyright (C) 2014 Cloudius Systems, Ltd.
 */

#ifndef CEPH_LW_SHARED_PTR_H_
#define CEPH_LW_SHARED_PTR_H_

#include <utility>
#include <type_traits>
#include <functional>
#include <iostream>

// This header defines a shared pointer facility, lw_shared_ptr<>,
// modeled after std::shared_ptr<>.
//
// Unlike std::shared_ptr<>, this implementation is thread
// safe, and two pointers sharing the same object must not be used in
// different threads.
//
// lw_shared_ptr<> is the more lightweight variant, with a lw_shared_ptr<>
// occupying just one machine word, and adding just one word to the shared
// object.  However, it does not support polymorphism.
//
// It supports shared_from_this() via enable_shared_from_this<>
// and lw_enable_shared_from_this<>().
//

// 轻量共享指针仅用普通整数计数，同一对象的引用操作不能跨线程并发执行。
template <typename T>
class lw_shared_ptr;

// 允许已受管对象从自身取得另一份共享引用。
template <typename T>
class enable_lw_shared_from_this;

// 此处只前置声明另一种基类，下方轻量指针按轻量基类选择布局。
template <typename T>
class enable_shared_from_this;

// 由构造参数直接创建一份带计数的对象。
template <typename T, typename... A>
lw_shared_ptr<T> make_lw_shared(A&&... a);

// 从右值构造新的受管对象，原值可以被移走。
template <typename T>
lw_shared_ptr<T> make_lw_shared(T&& a);

// 从左值构造独立对象，不接管左值本身的地址。
template <typename T>
lw_shared_ptr<T> make_lw_shared(T& a);

// 内嵌计数和外层包装共用这个基类，指针只需保存基类地址。
struct lw_shared_ptr_counter_base {
    // 首个句柄创建前计数为零，增减没有锁或原子操作。
    long _count = 0;
};


namespace internal {

// 按对象布局选择从计数地址取值和销毁对象的方式。
template <class T, class U>
struct lw_shared_ptr_accessors;

// 对象自身带计数时可从基类地址还原完整对象。
template <class T>
struct lw_shared_ptr_accessors_esft;

// 普通值需要通过包装对象找到独立的值成员。
template <class T>
struct lw_shared_ptr_accessors_no_esft;

}


// We want to support two use cases for shared_ptr<T>:
//
//   1. T is any type (primitive or class type)
//
//   2. T is a class type that inherits from enable_shared_from_this<T>.
//
// In the first case, we must wrap T in an object containing the counter,
// since T may be a primitive type and cannot be a base class.
//
// In the second case, we want T to reach the counter through its
// enable_shared_from_this<> base class, so that we can implement
// shared_from_this().
//
// To implement those two conflicting requirements (T alongside its counter;
// T inherits from an object containing the counter) we use std::conditional<>
// and some accessor functions to select between two implementations.


// CRTP from this to enable shared_from_this:
// TCP 控制块通过继承嵌入计数，异步回调能从现有对象取得共享引用。
template <typename T>
class enable_lw_shared_from_this : private lw_shared_ptr_counter_base {
    // 在基类内部保留派生类型的别名。
    using ctor = T;
protected:
    // 默认构造让计数基类从零开始。
    enable_lw_shared_from_this() noexcept {}
    // 移动构造新对象时重新初始化计数，原对象的持有者仍指向原地址。
    enable_lw_shared_from_this(enable_lw_shared_from_this&&) noexcept {}
    // 复制对象内容也不能复制原对象的引用数。
    enable_lw_shared_from_this(const enable_lw_shared_from_this&) noexcept {}
    // 复制赋值不改变目标对象现有的持有关系。
    enable_lw_shared_from_this& operator=(const enable_lw_shared_from_this&) noexcept { return *this; }
    // 移动赋值同样保留目标地址上的引用计数。
    enable_lw_shared_from_this& operator=(enable_lw_shared_from_this&&) noexcept { return *this; }
public:
    // 仅对已经按此布局受管的对象调用，返回值与原持有者共同负责销毁。
    lw_shared_ptr<T> shared_from_this();
    // 只读对象取得只读共享引用，仍使用同一计数。
    lw_shared_ptr<const T> shared_from_this() const;

    // 允许句柄和访问器穿过私有继承关系访问计数基类。
    template <typename X>
    friend class lw_shared_ptr;
    template <typename X>
    friend class ::internal::lw_shared_ptr_accessors_esft;
    template <typename X, class Y>
    friend class ::internal::lw_shared_ptr_accessors;
};

// 不继承计数基类的值与计数一起分配在包装对象中。
template <typename T>
struct shared_ptr_no_esft : private lw_shared_ptr_counter_base {
    // 对外解引用得到这个成员，最后释放时须删除整个包装。
    T _value;

    // 无构造参数时使用包装的默认构造。
    shared_ptr_no_esft() = default;
    // 从只读左值复制出独立的受管值。
    shared_ptr_no_esft(const T& x) : _value(x) {}
    // 将右值内容移入包装内的成员。
    shared_ptr_no_esft(T&& x) : _value(std::move(x)) {}
    // 将多个参数直接转发给值成员的构造函数。
    template <typename... A>
    shared_ptr_no_esft(A&&... a) : _value(std::forward<A>(a)...) {}

    // 授权句柄和访问器在包装地址与私有计数基类之间转换。
    template <typename X>
    friend class lw_shared_ptr;
    template <typename X>
    friend class ::internal::lw_shared_ptr_accessors_no_esft;
    template <typename X, class Y>
    friend class ::internal::lw_shared_ptr_accessors;
};


// 不完整类型可专门指定销毁函数，所有使用点须看到一致的特化。
/// Extension point: the user may override this to change how \ref lw_shared_ptr objects are destroyed,
/// primarily so that incomplete classes can be used.
///
/// Customizing the deleter requires that \c T be derived from \c enable_lw_shared_from_this<T>.
/// The specialization must be visible for all uses of \c lw_shared_ptr<T>.
///
/// To customize, the template must have a `static void dispose(T*)` operator that disposes of
/// the object.
template <typename T>
struct lw_shared_ptr_deleter;  // No generic implementation

namespace internal {

// 内嵌计数路径直接管理派生对象，不再分配包装。
template <typename T>
struct lw_shared_ptr_accessors_esft {
    // 创建对象时去掉顶层只读限定，访问权限由句柄类型表达。
    using concrete_type = std::remove_const_t<T>;
    // 从内嵌基类指针还原派生对象地址。
    static T* to_value(lw_shared_ptr_counter_base* counter) {
        return static_cast<T*>(counter);
    }
    // 最后一个引用消失时按派生类型销毁整个对象。
    static void dispose(lw_shared_ptr_counter_base* counter) {
        delete static_cast<T*>(counter);
    }
    // 取值转换已在类内定义，此布局无需额外实例化操作。
    static void instantiate_to_value(lw_shared_ptr_counter_base* p) {
        // since to_value() is defined above, we don't need to do anything special
        // to force-instantiate it
    }
};

// 普通类型通过包装成员取值，释放时仍以整个包装为单位。
template <typename T>
struct lw_shared_ptr_accessors_no_esft {
    // 工厂分配的是含计数和值的完整包装。
    using concrete_type = shared_ptr_no_esft<T>;
    // 先还原包装再返回成员地址，计数地址不能直接当作值地址。
    static T* to_value(lw_shared_ptr_counter_base* counter) {
        return &static_cast<concrete_type*>(counter)->_value;
    }
    // 删除包装同时结束其值成员的寿命。
    static void dispose(lw_shared_ptr_counter_base* counter) {
        delete static_cast<concrete_type*>(counter);
    }
    // 与其他布局保留相同工厂入口，这里无需延迟定义取值操作。
    static void instantiate_to_value(lw_shared_ptr_counter_base* p) {
        // since to_value() is defined above, we don't need to do anything special
        // to force-instantiate it
    }
};

// Generic case: lw_shared_ptr_deleter<T> is not specialized, select
// implementation based on whether T inherits from enable_lw_shared_from_this<T>.
// 没有专用删除器时，按是否继承轻量共享基类在编译期选择布局。
template <typename T, typename U = void>
struct lw_shared_ptr_accessors : std::conditional_t<
         std::is_base_of<enable_lw_shared_from_this<T>, T>::value,
         lw_shared_ptr_accessors_esft<T>,
         lw_shared_ptr_accessors_no_esft<T>> {
};

// Overload when lw_shared_ptr_deleter<T> specialized
// 删除器特化能完成花括号构造时，优先走自定义销毁路径。
template <typename T>
struct lw_shared_ptr_accessors<T, std::void_t<decltype(lw_shared_ptr_deleter<T>{})>> {
    // 此路径要求对象自身携带计数，工厂直接分配该类型。
    using concrete_type = T;
    // 计数到对象的转换可留到类型完整处定义。
    static T* to_value(lw_shared_ptr_counter_base* counter);
    // 归零时将还原出的对象地址交给专用删除器。
    static void dispose(lw_shared_ptr_counter_base* counter) {
        lw_shared_ptr_deleter<T>::dispose(to_value(counter));
    }
    // 在创建对象处引用取值函数，让完整类型可见时实例化转换。
    static void instantiate_to_value(lw_shared_ptr_counter_base* p) {
        // instantiate to_value(); must be defined by shared_ptr_incomplete.hh
        to_value(p);
    }
};

}

// 句柄通过一个计数指针共享对象，TCP 连接表和待发送队列可各持一份。
template <typename T>
class lw_shared_ptr {
    // 可写和只读句柄共用相同的存储布局及释放逻辑。
    using accessors = ::internal::lw_shared_ptr_accessors<std::remove_const_t<T>>;
    // 工厂按选定布局构造对象本身或带计数的包装。
    using concrete_type = typename accessors::concrete_type;
    // 空指针表示没有持有对象，非空时指向计数基类部分。
    mutable lw_shared_ptr_counter_base* _p = nullptr;
private:
    // 从内部计数地址建立一份引用，工厂和从自身取引用都走这里。
    lw_shared_ptr(lw_shared_ptr_counter_base* p) noexcept : _p(p) {
        // 空地址无需记账，非空地址新增一个持有者。
        if (_p) {
            ++_p->_count;
        }
    }
    // 统一分配和构造受管存储，再生成首个共享句柄。
    template <typename... A>
    static lw_shared_ptr make(A&&... a) {
        // 将参数按原值类别转发到实际分配类型。
        auto p = new concrete_type(std::forward<A>(a)...);
        // 为允许延后定义取值转换的布局提供实例化位置。
        accessors::instantiate_to_value(p);
        // 通过内部构造增加一次引用，返回的句柄承担释放责任。
        return lw_shared_ptr(p);
    }
public:
    // 对外暴露实际可访问的元素类型，保留只读限定。
    using element_type = T;

    // 默认空句柄不分配对象。
    lw_shared_ptr() noexcept = default;
    // 从空指针构造时沿用默认空状态。
    lw_shared_ptr(std::nullptr_t) noexcept : lw_shared_ptr() {}
    // 复制句柄只共享原有计数地址，不复制受管值。
    lw_shared_ptr(const lw_shared_ptr& x) noexcept : _p(x._p) {
        // 仅非空副本需要为将来的析构增加一次计数。
        if (_p) {
            ++_p->_count;
        }
    }
    // 移动直接接管原有引用，持有者总数不变。
    lw_shared_ptr(lw_shared_ptr&& x) noexcept  : _p(x._p) {
        // 让源句柄析构时跳过递减。
        x._p = nullptr;
    }
    // 析构释放当前份额，只有最后一个持有者负责销毁对象。
    [[gnu::always_inline]]
    ~lw_shared_ptr() {
        // 短路跳过空句柄，非空时先递减再判断是否归零。
        if (_p && !--_p->_count) {
            // 按真实存储布局释放，避免把包装内的成员当作独立分配。
            accessors::dispose(_p);
        }
    }
    // 复制赋值让当前句柄改为共享来源对象。
    lw_shared_ptr& operator=(const lw_shared_ptr& x) noexcept {
        // 指向相同计数时无需重建，也避免自赋值释放唯一引用。
        if (_p != x._p) {
            // 先释放旧份额，可能在此销毁旧对象。
            this->~lw_shared_ptr();
            // 在原位置复制构造句柄，为新对象增加引用。
            new (this) lw_shared_ptr(x);
        }
        return *this;
    }
    // 移动赋值接管另一句柄的份额。
    lw_shared_ptr& operator=(lw_shared_ptr&& x) noexcept {
        // 同一计数地址直接跳过，因此两个别名之间移动赋值不会清空来源。
        if (_p != x._p) {
            // 先结束旧句柄的持有关系。
            this->~lw_shared_ptr();
            // 原地移动构造，来源变空且新对象的计数不变。
            new (this) lw_shared_ptr(std::move(x));
        }
        return *this;
    }
    // 通过赋入空句柄释放原来的引用。
    lw_shared_ptr& operator=(std::nullptr_t) noexcept {
        return *this = lw_shared_ptr();
    }
    // 从值赋入会建立新对象，函数声明不抛异常，分配异常逸出会终止进程。
    lw_shared_ptr& operator=(T&& x) noexcept {
        // 先释放原对象的份额，再为新值创建独立存储。
        this->~lw_shared_ptr();
        // 工厂接管右值，返回的句柄在当前位置接替旧句柄。
        new (this) lw_shared_ptr(make_lw_shared<T>(std::move(x)));
        return *this;
    }

    // 解引用前调用者须确认非空，取值过程不增加引用。
    T& operator*() const noexcept { return *accessors::to_value(_p); }
    // 成员访问直接借用对象地址，调用期间需有持有者存活。
    T* operator->() const noexcept { return accessors::to_value(_p); }
    // 获取允许为空的借用指针，不转移所有权。
    T* get() const noexcept {
        // 非空时按布局换算出值地址。
        if (_p) {
            return accessors::to_value(_p);
        } else {
            // 空句柄直接返回空地址，避免访问包装成员。
            return nullptr;
        }
    }

    // 查询当前持有份数，读取不会延长对象寿命。
    long int use_count() const noexcept {
        if (_p) {
            // 所有别名共用这一计数，包含当前句柄自身。
            return _p->_count;
        } else {
            // 空句柄没有受管对象，按零份返回。
            return 0;
        }
    }

    // 转为只读句柄时共享同一对象，返回值另占一份引用。
    operator lw_shared_ptr<const T>() const noexcept {
        return lw_shared_ptr<const T>(_p);
    }

    // 布尔判断只检查是否持有对象，不检查连接状态。
    explicit operator bool() const noexcept {
        return _p;
    }

    // 非空句柄的计数恰为一才独占，空句柄不能直接调用。
    bool owned() const noexcept {
        return _p->_count == 1;
    }

    // 与只读句柄按计数地址判等，两个空句柄也相等。
    bool operator==(const lw_shared_ptr<const T>& x) const {
        return _p == x._p;
    }

    // 对同一身份判断取反，不比较受管对象内容。
    bool operator!=(const lw_shared_ptr<const T>& x) const {
        return !operator==(x);
    }

    // 与可写句柄比较时沿用相同的对象身份规则。
    bool operator==(const lw_shared_ptr<std::remove_const_t<T>>& x) const {
        return _p == x._p;
    }

    // 可写句柄指向不同计数地址时判为不等。
    bool operator!=(const lw_shared_ptr<std::remove_const_t<T>>& x) const {
        return !operator==(x);
    }

    // 与只读句柄按计数指针比较先后，不读取对象值。
    bool operator<(const lw_shared_ptr<const T>& x) const {
        return _p < x._p;
    }

    // 与可写句柄也比较计数地址，保持两种访问权限下的比较方式一致。
    bool operator<(const lw_shared_ptr<std::remove_const_t<T>>& x) const {
        return _p < x._p;
    }

    // 允许不同只读限定的句柄共享内部计数地址。
    template <typename U>
    friend class lw_shared_ptr;

    // 三种工厂重载都需要访问私有创建函数。
    template <typename X, typename... A>
    friend lw_shared_ptr<X> make_lw_shared(A&&...);

    template <typename U>
    friend lw_shared_ptr<U> make_lw_shared(U&&);

    template <typename U>
    friend lw_shared_ptr<U> make_lw_shared(U&);

    // 允许内嵌基类从自身地址构造新的计数句柄。
    template <typename U>
    friend class enable_lw_shared_from_this;
};

// TCP 创建控制块时通过此入口把协议实例和连接标识转交构造函数。
template <typename T, typename... A>
inline
lw_shared_ptr<T> make_lw_shared(A&&... a) {
    return lw_shared_ptr<T>::make(std::forward<A>(a)...);
}

// 单个右值由工厂移入新分配的受管存储。
template <typename T>
inline
lw_shared_ptr<T> make_lw_shared(T&& a) {
    return lw_shared_ptr<T>::make(std::move(a));
}

// 左值保持左值传入工厂，新对象拥有自己的计数。
template <typename T>
inline
lw_shared_ptr<T> make_lw_shared(T& a) {
    return lw_shared_ptr<T>::make(a);
}

// 从受管对象自身增加引用，使地址解析回调等待期间控制块仍然存活。
template <typename T>
inline
lw_shared_ptr<T>
enable_lw_shared_from_this<T>::shared_from_this() {
    return lw_shared_ptr<T>(this);
}

// 只读路径允许更新引用计数，返回的句柄仍限制对对象的写入。
template <typename T>
inline
lw_shared_ptr<const T>
enable_lw_shared_from_this<T>::shared_from_this() const {
    return lw_shared_ptr<const T>(const_cast<enable_lw_shared_from_this*>(this));
}

template <typename T>
static inline
std::ostream& operator<<(std::ostream& out, const lw_shared_ptr<T>& p) {
    if (!p) {
        return out << "null";
    }
    return out << *p;
}

namespace std {

  // 散列表按对象身份索引句柄，受管值内容变化不改变键的散列。
  template <typename T>
  struct hash<lw_shared_ptr<T>> : private hash<T*> {
    // 使用借用的元素地址计算指针散列，空句柄也可参与计算。
    size_t operator()(const lw_shared_ptr<T>& p) const {
        return hash<T*>::operator()(p.get());
    }
  };

}

#endif /* CEPH_LW_SHARED_PTR_H_ */
