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

#ifndef CEPH_COMMON_DELETER_H
#define CEPH_COMMON_DELETER_H

#include <atomic>
#include <cstdlib>
#include <new>
#include <utility>

/// \addtogroup memory-module
/// @{

/// Provides a mechanism for managing the lifetime of a buffer.
///
/// A \c deleter is an object that is used to inform the consumer
/// of some buffer (not referenced by the deleter itself) how to
/// delete the buffer.  This can be by calling an arbitrary function
/// or destroying an object carried by the deleter.  Examples of
/// a deleter's encapsulated actions are:
///
///  - calling \c std::free(p) on some captured pointer, p
///  - calling \c delete \c p on some captured pointer, p
///  - decrementing a reference count somewhere
///
/// A deleter performs its action from its destructor.
// 将缓冲区释放责任与数据指针分开传递，最后一份责任归还时执行清理。
class deleter final {
 public:
  /// \cond internal
  // 共享节点统一保存引用数和下一段清理链。
  struct impl;
  // 用独立标签区分直接释放的地址和需要引用计数的节点。
  struct raw_object_tag {};
  /// \endcond
 private:
  // if bit 0 set, point to object to be freed directly.
  // 空指针表示没有动作，最低位为一表示编码过的原始地址。
  impl* _impl = nullptr;
 public:
  /// Constructs an empty deleter that does nothing in its destructor.
  // 默认空句柄可作为清理链终点。
  deleter() = default;
  // 禁止隐式复制释放责任，共享必须显式增加引用。
  deleter(const deleter&) = delete;
  /// Moves a deleter.
  // 搬走指针后清空来源，避免两个析构函数重复执行同一动作。
  deleter(deleter&& x) noexcept : _impl(x._impl) { x._impl = nullptr; }
  /// \cond internal
  // 接管已计入引用数的一份节点所有权，此处不再递增。
  explicit deleter(impl* i) : _impl(i) {}
  // 把可由标准释放函数回收的对齐地址编码到指针中。
  deleter(raw_object_tag tag, void* object)
          : _impl(from_raw_object(object)) {}
  /// \endcond
  /// Destroys the deleter and carries out the encapsulated action.
  // 析构时区分直接释放与归还共享引用。
  ~deleter();
  // 移动赋值会先归还目标原有的清理责任。
  deleter& operator=(deleter&& x);
  // 禁止通过普通赋值复制节点指针。
  deleter& operator=(deleter&) = delete;
  /// Performs a sharing operation.  The encapsulated action will only
  /// be carried out after both the original deleter and the returned
  /// deleter are both destroyed.
  ///
  /// \return a deleter with the same encapsulated action as this one.
  // 创建共同负责同一动作的句柄，首次共享可能分配计数节点。
  deleter share();
  /// Checks whether the deleter has an associated action.
  // 只判断是否携带动作，不代表当前独占节点。
  explicit operator bool() const { return bool(_impl); }
  /// \cond internal
  // 用传入节点替换原责任，旧动作可能在此同步触发。
  void reset(impl* i) {
    this->~deleter();
    // 在原位置重新建立句柄，不额外取得引用。
    new (this) deleter(i);
  }
  /// \endcond
  /// Appends another deleter to this deleter.  When this deleter is
  /// destroyed, both encapsulated actions will be carried out.
  // 移入另一条清理链，调用方应串行修改链结构。
  void append(deleter d);
 private:
  // 检查最低位以决定能否按共享节点解引用。
  static bool is_raw_object(impl* i) {
    auto x = reinterpret_cast<uintptr_t>(i);
    return x & 1;
  }
  // 对当前句柄应用同一标记规则。
  bool is_raw_object() const {
    return is_raw_object(_impl);
  }
  // 去掉标记位后才得到可传给释放函数的地址。
  static void* to_raw_object(impl* i) {
    auto x = reinterpret_cast<uintptr_t>(i);
    return reinterpret_cast<void*>(x & ~uintptr_t(1));
  }
  // 从当前句柄恢复缓冲区地址。
  void* to_raw_object() const {
    return to_raw_object(_impl);
  }
  // 借用对齐地址的空闲低位，省去独占时的节点分配。
  impl* from_raw_object(void* object) {
    auto x = reinterpret_cast<uintptr_t>(object);
    return reinterpret_cast<impl*>(x | 1);
  }
};

/// \cond internal
// 共享节点负责串接清理动作，原子计数只协调引用归还。
struct deleter::impl {
  // 计数归零的线程负责销毁节点并触发派生类动作。
  std::atomic_uint refs;
  // 节点析构时再归还后继句柄持有的引用。
  deleter next;
  // 初始引用属于接管新节点的句柄，后继链直接移入。
  impl(deleter next) : refs(1), next(std::move(next)) {}
  // 经基类指针删除时先执行具体节点的清理。
  virtual ~impl() {}
};
/// \endcond

// 在当前线程同步归还一份释放责任。
inline deleter::~deleter() {
  // 独占原始地址没有计数节点，解码释放后立即返回。
  if (is_raw_object()) {
    std::free(to_raw_object());
    return;
  }
  // 空句柄无需操作，共享节点只有最后一个持有者能删除。
  if (_impl && --_impl->refs == 0) {
    delete _impl;
  }
}

// 移动赋值通过析构和原位构造替换当前动作。
inline deleter& deleter::operator=(deleter&& x) {
  // 自移动时不能先销毁仍要读取的源句柄。
  if (this != &x) {
    // 先结清旧引用，再从来源移走新指针。
    this->~deleter();
    new (this) deleter(std::move(x));
  }
  return *this;
}

/// \cond internal
// 以可调用对象承载具体的缓冲归还动作。
template <typename Deleter>
struct lambda_deleter_impl final : deleter::impl {
  // 节点持有回调及其捕获状态，直到最后一次释放。
  Deleter del;
  // 将后继交给基类，当前回调保存在派生部分。
  lambda_deleter_impl(deleter next, Deleter&& del)
          : impl(std::move(next)), del(std::move(del)) {}
  // 先调用当前回调，随后基类成员才归还后继引用。
  ~lambda_deleter_impl() override { del(); }
};

// 通过保存对象延长其寿命，释放时依靠成员析构。
template <typename Object>
struct object_deleter_impl final : deleter::impl {
  // 可持有另一份清理句柄，使其按原计数独立释放。
  Object obj;
  // 同时接管需延寿的对象及后继动作。
  object_deleter_impl(deleter next, Object&& obj)
          : impl(std::move(next)), obj(std::move(obj)) {}
};

// 为对象和后继分配共同的节点，返回初始引用。
template <typename Object>
inline
object_deleter_impl<Object>* make_object_deleter_impl(deleter next, Object obj) {
  return new object_deleter_impl<Object>(std::move(next), std::move(obj));
}
/// \endcond

/// Makes a \ref deleter that encapsulates the action of
/// destroying an object, as well as running another deleter.  The input
/// object is moved to the deleter, and destroyed when the deleter is destroyed.
///
/// \param d deleter that will become part of the new deleter's encapsulated action
/// \param o object whose destructor becomes part of the new deleter's encapsulated action
/// \related deleter
// 把可调用对象放到已有清理链之前，销毁节点时会实际调用它。
template <typename Object>
deleter make_deleter(deleter next, Object o) {
  return deleter(new lambda_deleter_impl<Object>(std::move(next), std::move(o)));
}

/// Makes a \ref deleter that encapsulates the action of destroying an object.  The input
/// object is moved to the deleter, and destroyed when the deleter is destroyed.
///
/// \param o object whose destructor becomes the new deleter's encapsulated action
/// \related deleter
// 用空后继创建单独的回调节点。
template <typename Object>
deleter make_deleter(Object o) {
  return make_deleter(deleter(), std::move(o));
}

/// \cond internal
// 将直接释放动作提升为可以共享或链接的节点。
struct free_deleter_impl final : deleter::impl {
  // 保存解码后的实际分配地址。
  void* obj;
  // 新的释放节点从一份引用和空后继开始。
  free_deleter_impl(void* obj) : impl(deleter()), obj(obj) {}
  // 最后一次引用归还才释放原缓冲区。
  ~free_deleter_impl() override { std::free(obj); }
};
/// \endcond

// 共享清理动作而不复制缓冲区内容。
inline deleter deleter::share() {
  // 空动作共享后仍为空，无需分配。
  if (!_impl) {
    return deleter();
  }
  // 直接地址没有计数器，先替换为带标准释放动作的节点。
  if (is_raw_object()) {
    _impl = new free_deleter_impl(to_raw_object());
  }
  // 为返回的句柄预先加一份引用，原句柄继续有效。
  ++_impl->refs;
  return deleter(_impl);
}

// Appends 'd' to the chain of deleters. Avoids allocation if possible. For
// performance reasons the current chain should be shorter and 'd' should be
// longer.
// 沿当前链寻找接入点，把传入链的所有权整体接到末尾。
inline void deleter::append(deleter d) {
  // 空链不改变当前释放顺序。
  if (!d._impl) {
    return;
  }
  // 同时跟踪节点和指向它的句柄，以便原位替换节点。
  impl* next_impl = _impl;
  deleter* next_d = this;
  // 逐个检查已有动作，直到遇到空后继。
  while (next_impl) {
    // 遇到传入链的头节点就停止，避免把该节点再次接回自身。
    if (next_impl == d._impl)
      return ;
    // 原始地址无法保存后继，先把它提升为可链接的节点。
    if (is_raw_object(next_impl)) {
      next_d->_impl = next_impl = new free_deleter_impl(to_raw_object(next_impl));
    }
    // 共享节点需要额外包装，以便当前链拥有自己的连接位置。
    if (next_impl->refs != 1) {
      // 包装节点持有旧节点的一份引用，并从旧节点移走原后继。
      next_d->_impl = next_impl = make_object_deleter_impl(std::move(next_impl->next), deleter(next_impl));
    }
    // 继续沿调整后的后继查找链尾。
    next_d = &next_impl->next;
    next_impl = next_d->_impl;
  }
  // 空句柄接管传入链头，再清空形参以免退出时重复归还。
  next_d->_impl = d._impl;
  d._impl = nullptr;
}

/// Makes a deleter that calls \c std::free() when it is destroyed.
///
/// \param obj object to free.
/// \related deleter
// 为单块可直接释放的内存创建无额外分配的句柄。
inline deleter make_free_deleter(void* obj) {
  // 空地址不生成带标记的伪指针。
  if (!obj) {
    return deleter();
  }
  // 非空地址先用低位编码，首次共享时才分配节点。
  return deleter(deleter::raw_object_tag(), obj);
}

/// Makes a deleter that calls \c std::free() when it is destroyed, as well
/// as invoking the encapsulated action of another deleter.
///
/// \param d deleter to invoke.
/// \param obj object to free.
/// \related deleter
// 需要后继时用回调节点先释放本块内存，再归还已有链。
inline deleter make_free_deleter(deleter next, void* obj) {
  return make_deleter(std::move(next), [obj] () mutable { std::free(obj); });
}

/// \see make_deleter(Object)
/// \related deleter
// 移入对象并依靠其析构函数清理，无需对象提供调用运算符。
template <typename T>
inline deleter make_object_deleter(T&& obj) {
  return deleter{make_object_deleter_impl(deleter(), std::move(obj))};
}

/// \see make_deleter(deleter, Object)
/// \related deleter
// 在原有清理链之前持有对象，节点销毁时先析构对象成员。
template <typename T>
inline deleter make_object_deleter(deleter d, T&& obj) {
  return deleter{make_object_deleter_impl(std::move(d), std::move(obj))};
}

/// @}

#endif /* CEPH_COMMON_DELETER_H */
