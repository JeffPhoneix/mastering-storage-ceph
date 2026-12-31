// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <boost/intrusive_ptr.hpp>
#include <boost/smart_ptr/intrusive_ref_counter.hpp>

#include <seastar/core/smp.hh>
#include <seastar/core/future.hh>
#include <seastar/core/sharded.hh>

namespace crimson {

/**
 * local_shared_foreign_ptr
 *
 * See seastar/include/seastar/core/sharded.hh:foreign_ptr
 *
 * seastar::foreign_ptr wraps a smart ptr by proxying the copy() and destructor
 * operations back to the original core.  This works well except that copy()
 * requires a cross-core call.  We need a smart_ptr which allows cross-core
 * caching of (for example) OSDMaps, but we want to avoid the overhead inherent
 * in incrementing the source smart_ptr on every copy.  Thus,
 * local_shared_foreign_ptr maintains a core-local foreign_ptr back to the
 * original core instance with core-local ref counting.
 */
// 同一分片上的多个请求共用一份跨核引用，跨分片传递时需另取 foreign_ptr。
template <typename PtrType>
class local_shared_foreign_ptr {
  // 外层只在本分片增减计数，最后一份释放时由内层把原智能指针交回归属分片析构。
  seastar::lw_shared_ptr<seastar::foreign_ptr<PtrType>> ptr;

  /// Wraps a pointer object and remembers the current core.
  // 接收端接管已有的跨核引用，保留它记录的原分片。
  local_shared_foreign_ptr(seastar::foreign_ptr<PtrType> &&fptr)
    // 空输入不分配本地控制块，后续可仅凭外层是否为空判断有效性。
    : ptr(fptr ? seastar::make_lw_shared(std::move(fptr)) : nullptr) {
    // 禁止外层存在而内层为空，否则解引用与判空会得出不同结论。
    assert(!ptr || (ptr && *ptr));
  }

  // 让接收跨核引用的工厂统一建立内外两层指针的约束。
  template <typename T>
  friend local_shared_foreign_ptr<T> make_local_shared_foreign(
    seastar::foreign_ptr<T> &&);

public:
  // 沿用原智能指针的元素类型，保留只读映射等对象的 const 限定。
  using element_type = typename std::pointer_traits<PtrType>::element_type;
  // 裸指针只借用元素，不参与跨核引用计数。
  using pointer = element_type*;

  /// Constructs a null local_shared_foreign_ptr<>.
  // 默认空值可供请求在接收连接前占位。
  local_shared_foreign_ptr() = default;

  /// Constructs a null local_shared_foreign_ptr<>.
  // 显式传入空指针也不记录远端归属。
  local_shared_foreign_ptr(std::nullptr_t) : local_shared_foreign_ptr() {}

  /// Moves a local_shared_foreign_ptr<> to another object.
  // 移动时交出本地份额，无需向归属分片申请副本。
  local_shared_foreign_ptr(local_shared_foreign_ptr&& other) = default;

  /// Copies a local_shared_foreign_ptr<>
  // 同分片复制只增加外层计数，不能把这份计数直接带到另一分片。
  local_shared_foreign_ptr(const local_shared_foreign_ptr &other) = default;

  /// Releases reference to ptr eventually releasing the contained foreign_ptr
  // 其他本地副本仍在时，销毁当前句柄不会释放内层引用。
  ~local_shared_foreign_ptr() = default;

  /// Creates a copy of this foreign ptr. Only works if the stored ptr is copyable.
  // 需要再次跨核时异步复制原智能指针，调用方等待返回的独立跨核引用。
  seastar::future<seastar::foreign_ptr<PtrType>> get_foreign() const noexcept {
    assert(!ptr || (ptr && *ptr));
    // 非空时由归属分片执行复制，空值直接返回已就绪的空引用。
    return ptr ? ptr->copy() :
           seastar::make_ready_future<seastar::foreign_ptr<PtrType>>(nullptr);
  }

  /// Accesses the wrapped object.
  // 取引用前要求两层都有效，访问本身不会切换执行分片。
  element_type& operator*() const noexcept {
    assert(ptr && *ptr);
    return **ptr;
  }
  /// Accesses the wrapped object.
  // 成员访问直达原对象，调用方仍须遵守该对象的分片访问约束。
  element_type* operator->() const noexcept {
    assert(ptr && *ptr);
    return &**ptr;
  }

  /// Access the raw pointer to the wrapped object.
  // 允许空句柄查询地址，借出的地址不能单独延长对象寿命。
  pointer get() const noexcept {
    assert(!ptr || (ptr && *ptr));
    return ptr ? ptr->get() : nullptr;
  }

  /// Return the owner-shard of the contained foreign_ptr.
  // 查询原智能指针的归属，空句柄以当前分片作为回退值。
  unsigned get_owner_shard() const noexcept {
    assert(!ptr || (ptr && *ptr));
    return ptr ? ptr->get_owner_shard() : seastar::this_shard_id();
  }

  /// Checks whether the wrapped pointer is non-null.
  // 构造时已排除内空外非空的状态，因此布尔判断只看外层。
  operator bool() const noexcept {
    assert(!ptr || (ptr && *ptr));
    return static_cast<bool>(ptr);
  }

  /// Move-assigns a \c local_shared_foreign_ptr<>.
  // 用移入的本地份额替换旧份额，旧对象可能因此释放最后一份引用。
  local_shared_foreign_ptr& operator=(local_shared_foreign_ptr&& other) noexcept {
    ptr = std::move(other.ptr);
    return *this;
  }

  /// Copy-assigns a \c local_shared_foreign_ptr<>.
  // 赋值后双方共享同一份 foreign_ptr，无需等待远端复制。
  local_shared_foreign_ptr& operator=(const local_shared_foreign_ptr& other) noexcept {
    ptr = other.ptr;
    return *this;
  }

  /// Reset the containing ptr
  // 只撤销当前句柄的持有关系，其他副本仍可访问对象。
  void reset() noexcept {
    assert(!ptr || (ptr && *ptr));
    ptr = nullptr;
  }
};

/// Wraps a smart_ptr T in a local_shared_foreign_ptr<>.
// PG 分片接收连接时走此重载，移动已有引用而保留连接原来的归属。
template <typename T>
local_shared_foreign_ptr<T> make_local_shared_foreign(
  seastar::foreign_ptr<T> &&ptr) {
  return local_shared_foreign_ptr<T>(std::move(ptr));
}

/// Wraps ptr in a local_shared_foreign_ptr<>.
// 从普通智能指针建立跨核引用时，以当前分片为归属。
template <typename T>
local_shared_foreign_ptr<T> make_local_shared_foreign(T &&ptr) {
  // 跳过空指针的跨核包装，再复用接收端的构造规则。
  return make_local_shared_foreign<T>(
    ptr ? seastar::make_foreign(std::forward<T>(ptr)) : nullptr);
}

// 判断是否指向同一对象，分别包装同一对象的两个控制块也可相等。
template <typename T, typename U>
inline bool operator==(const local_shared_foreign_ptr<T> &x,
                       const local_shared_foreign_ptr<U> &y) {
  return x.get() == y.get();
}

// 右侧为空时检查底层地址，允许尚未绑定对象的句柄。
template <typename T>
inline bool operator==(const local_shared_foreign_ptr<T> &x, std::nullptr_t) {
  return x.get() == nullptr;
}

// 空值写在左侧时沿用同一判空语义。
template <typename T>
inline bool operator==(std::nullptr_t, const local_shared_foreign_ptr<T>& y) {
  return nullptr == y.get();
}

// 地址不同即视为不同对象，内容相同的两份映射也可能不等。
template <typename T, typename U>
inline bool operator!=(const local_shared_foreign_ptr<T> &x,
                       const local_shared_foreign_ptr<U> &y) {
  return x.get() != y.get();
}

// 与右侧空值比较时，有对象才返回真。
template <typename T>
inline bool operator!=(const local_shared_foreign_ptr<T> &x, std::nullptr_t) {
  return x.get() != nullptr;
}

// 左侧为空时同样只检查右侧借出的地址。
template <typename T>
inline bool operator!=(std::nullptr_t, const local_shared_foreign_ptr<T>& y) {
  return nullptr != y.get();
}

// 顺序比较直接使用元素地址，不表达分片号或映射版本的先后。
template <typename T, typename U>
inline bool operator<(const local_shared_foreign_ptr<T> &x,
                      const local_shared_foreign_ptr<U> &y) {
  return x.get() < y.get();
}

// 右侧为空的顺序重载直接沿用裸指针表达式，不执行判空转换。
template <typename T>
inline bool operator<(const local_shared_foreign_ptr<T> &x, std::nullptr_t) {
  return x.get() < nullptr;
}

// 左侧为空时保留原操作数顺序，不把空值替换成分片号。
template <typename T>
inline bool operator<(std::nullptr_t, const local_shared_foreign_ptr<T>& y) {
  return nullptr < y.get();
}

// 两个句柄的非严格顺序同样取决于地址。
template <typename T, typename U>
inline bool operator<=(const local_shared_foreign_ptr<T> &x,
                       const local_shared_foreign_ptr<U> &y) {
  return x.get() <= y.get();
}

// 右边界为 nullptr 时直接交给底层指针比较。
template <typename T>
inline bool operator<=(const local_shared_foreign_ptr<T> &x, std::nullptr_t) {
  return x.get() <= nullptr;
}

// 左边界为 nullptr 时不交换比较方向。
template <typename T>
inline bool operator<=(std::nullptr_t, const local_shared_foreign_ptr<T>& y) {
  return nullptr <= y.get();
}

// 大于关系比较原对象地址，忽略本地引用份数。
template <typename T, typename U>
inline bool operator>(const local_shared_foreign_ptr<T> &x,
                      const local_shared_foreign_ptr<U> &y) {
  return x.get() > y.get();
}

// 此重载保留空值作为大于比较的右操作数。
template <typename T>
inline bool operator>(const local_shared_foreign_ptr<T> &x, std::nullptr_t) {
  return x.get() > nullptr;
}

// 此处把空值放在左侧与借用地址比较。
template <typename T>
inline bool operator>(std::nullptr_t, const local_shared_foreign_ptr<T>& y) {
  return nullptr > y.get();
}

// 大于等于关系也不解引用对象内容。
template <typename T, typename U>
inline bool operator>=(const local_shared_foreign_ptr<T> &x,
                       const local_shared_foreign_ptr<U> &y) {
  return x.get() >= y.get();
}

// 空值作为右界参与地址表达式，不能据此推断对象是否可用。
template <typename T>
inline bool operator>=(const local_shared_foreign_ptr<T> &x, std::nullptr_t) {
  return x.get() >= nullptr;
}

// 空值作为左界时也没有额外定义地址排序规则。
template <typename T>
inline bool operator>=(std::nullptr_t, const local_shared_foreign_ptr<T>& y) {
  return nullptr >= y.get();
}

}

namespace std {

// 哈希与相等比较都依据元素地址，避免同一对象因包装不同而落入不同桶。
template <typename T>
struct hash<crimson::local_shared_foreign_ptr<T>>
    : private hash<typename std::pointer_traits<T>::element_type *> {
  // 复用元素指针的哈希实现，空句柄也可直接取哈希。
  size_t operator()(const crimson::local_shared_foreign_ptr<T>& p) const {
    return hash<typename std::pointer_traits<T>::element_type *>::operator()(p.get());
  }
};

}

namespace seastar {

// 向 Seastar 声明该包装可参与要求智能指针的模板分派。
template<typename T>
struct is_smart_ptr<crimson::local_shared_foreign_ptr<T>> : std::true_type {};

}
