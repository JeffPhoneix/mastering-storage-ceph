// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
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

#ifndef CEPH_CIRCULAR_BUFFER_HH_
#define CEPH_CIRCULAR_BUFFER_HH_

// A growable double-ended queue container that can be efficiently
// extended (and shrunk) from both ends.  Implementation is a single
// storage vector.
//
// Similar to libstdc++'s std::deque, except that it uses a single level
// store, and so is more efficient for simple stored items.
// Similar to boost::circular_buffer_space_optimized, except it uses
// uninitialized storage for unoccupied elements (and thus move/copy
// constructors instead of move/copy assignments, which are less efficient).

#include <memory>
#include <algorithm>

#include "transfer.h"

// 为待发包和待轮询连接提供可扩容的双端队列。
template <typename T, typename Alloc = std::allocator<T>>
class circular_buffer {
  // 分配器和环形存储的边界随同一份状态移交。
  struct impl : Alloc {
    // 只在有效区间内构造对象，空闲槽保留原始空间。
    T* storage = nullptr;
    // begin, end interpreted (mod capacity)
    // 逻辑队首可在前插时按无符号规则回绕。
    size_t begin = 0;
    // 逻辑尾后位置与队首的差给出元素个数。
    size_t end = 0;
    // 槽数从零起步，首次分配后保持为二次幂。
    size_t capacity = 0;
  };
  // 容器独占这块存储及其中存活的对象。
  impl _impl;
 public:
  // 向标准队列适配器暴露元素类型和计数类型。
  using value_type = T;
  using size_type = size_t;
  // 区分可修改与只读访问的引用和指针。
  using reference = T&;
  using pointer = T*;
  using const_reference = const T&;
  using const_pointer = const T*;
 public:
  // 空队列延迟到首次插入才分配。
  circular_buffer() = default;
  // 移动构造接管整块存储。
  circular_buffer(circular_buffer&& X);
  // 禁止浅复制导致两份对象释放同一块内存。
  circular_buffer(const circular_buffer& X) = delete;
  // 析构时仍在队列内的元素也要释放。
  ~circular_buffer();
  // 已构造的队列不支持复制或移动赋值。
  circular_buffer& operator=(const circular_buffer&) = delete;
  circular_buffer& operator=(circular_buffer&&) = delete;
  // 复制一份数据到当前队首之前。
  void push_front(const T& data);
  // 前插时可移交数据持有的资源。
  void push_front(T&& data);
  // 直接在新首槽用实参构造元素。
  template <typename... A>
  void emplace_front(A&&... args);
  // 尾部追加副本，保留调用者原对象。
  void push_back(const T& data);
  // 接管待排队对象，适合移入报文。
  void push_back(T&& data);
  // 在尾槽直接构造，避免中间对象。
  template <typename... A>
  void emplace_back(A&&... args);
  // 读取首项前须确认队列非空。
  T& front();
  // 末项位于尾后游标之前。
  T& back();
  // 销毁首项，若需保留其内容应先移出。
  void pop_front();
  // 销毁末项并回退尾后位置。
  void pop_back();
  // 用逻辑游标判断是否还有待消费项。
  bool empty() const;
  // 返回存活对象数，单位为元素。
  size_t size() const;
  // 返回已分配的槽数，包含空闲槽。
  size_t capacity() const;
  // 下标相对当前队首，调用者负责检查范围。
  T& operator[](size_t idx);
  // 沿逻辑顺序访问，回调期间不应使缓存的存储地址失效。
  template <typename Func>
  void for_each(Func func);
  // access an element, may return wrong or destroyed element
  // only useful if you do not rely on data accuracy (e.g. prefetch)
  // 仅适合不依赖对象内容的访问，不能据此确认槽内有活对象。
  T& access_element_unsafe(size_t idx);
 private:
  // 扩容时把跨越物理末尾的两段重新排成连续区间。
  void expand();
  // 插入前检查剩余槽位，默认只需一个。
  void maybe_expand(size_t nr = 1);
  // 把逻辑位置映射回实际分配的数组。
  size_t mask(size_t idx) const;

  // 迭代器保留逻辑位置，跨越物理末尾时仍可顺序递增。
  template<typename CB, typename ValueType>
  struct cbiterator {
    // 距离采用有符号类型，元素的可写性由模板实参决定。
    using iterator_category = std::random_access_iterator_tag;
    using value_type = ValueType;
    using difference_type = std::ptrdiff_t;
    using pointer = ValueType*;
    using reference = ValueType&;

    // 解引用时才按当前容量折回物理槽。
    ValueType& operator*() const { return cb->_impl.storage[cb->mask(idx)]; }
    // 成员访问也从所属容器定位对象。
    ValueType* operator->() const { return &cb->_impl.storage[cb->mask(idx)]; }
    // prefix
    // 前置递增返回移动后的游标本身。
    cbiterator<CB, ValueType>& operator++() {
      idx++;
      return *this;
    }
    // postfix
    // 后置递增保留原位置供表达式使用。
    cbiterator<CB, ValueType> operator++(int unused) {
      auto v = *this;
      idx++;
      return v;
    }
    // prefix
    // 向队首方向移动一个逻辑位置。
    cbiterator<CB, ValueType>& operator--() {
      idx--;
      return *this;
    }
    // postfix
    // 后置递减返回回退前的副本。
    cbiterator<CB, ValueType> operator--(int unused) {
      auto v = *this;
      idx--;
      return v;
    }
    // 跳过若干元素时不改变原迭代器。
    cbiterator<CB, ValueType> operator+(difference_type n) const {
      return cbiterator<CB, ValueType>(cb, idx + n);
    }
    // 反向偏移也在逻辑坐标内计算。
    cbiterator<CB, ValueType> operator-(difference_type n) const {
      return cbiterator<CB, ValueType>(cb, idx - n);
    }
    // 原地前移指定的元素数。
    cbiterator<CB, ValueType>& operator+=(difference_type n) {
      idx += n;
      return *this;
    }
    // 原地回退时尚未访问存储。
    cbiterator<CB, ValueType>& operator-=(difference_type n) {
      idx -= n;
      return *this;
    }
    // 比较只看下标，调用者须保证迭代器来自同一队列。
    bool operator==(const cbiterator<CB, ValueType>& rhs) const {
      return idx == rhs.idx;
    }
    // 遍历到尾后位置时结束。
    bool operator!=(const cbiterator<CB, ValueType>& rhs) const {
      return idx != rhs.idx;
    }
    // 顺序比较直接使用无符号游标，逻辑计数回绕时需注意大小关系。
    bool operator<(const cbiterator<CB, ValueType>& rhs) const {
      return idx < rhs.idx;
    }
    // 较大关系也没有按物理槽排序。
    bool operator>(const cbiterator<CB, ValueType>& rhs) const {
      return idx > rhs.idx;
    }
    // 包含相同位置的下界比较。
    bool operator>=(const cbiterator<CB, ValueType>& rhs) const {
      return idx >= rhs.idx;
    }
    // 包含相同位置的上界比较。
    bool operator<=(const cbiterator<CB, ValueType>& rhs) const {
      return idx <= rhs.idx;
    }
    // 以逻辑位置差计算间距，不按容量取模。
    difference_type operator-(const cbiterator<CB, ValueType>& rhs) const {
      return idx - rhs.idx;
    }
   private:
    // 借用所属容器，迭代器不延长存储寿命。
    CB* cb;
    // 保存绝对逻辑位置，区别于相对队首的下标。
    size_t idx;
    // 由容器配对自身地址与起止位置。
    cbiterator<CB, ValueType>(CB* b, size_t i) : cb(b), idx(i) {}
    friend class circular_buffer;
  };
  friend class iterator;

 public:
  // 可写游标指向原元素。
  typedef cbiterator<circular_buffer, T> iterator;
  // 只读游标同时约束容器和返回的元素类型。
  typedef cbiterator<const circular_buffer, const T> const_iterator;

  // 从当前队首开始可写遍历。
  iterator begin() {
    return iterator(this, _impl.begin);
  }
  // 常量队列从相同位置开始只读遍历。
  const_iterator begin() const {
    return const_iterator(this, _impl.begin);
  }
  // 用尾后计数标识终点，满队列也能与起点区分。
  iterator end() {
    return iterator(this, _impl.end);
  }
  // 常量终点不能作为有效元素解引用。
  const_iterator end() const {
    return const_iterator(this, _impl.end);
  }
  // 显式请求只读起点。
  const_iterator cbegin() const {
    return const_iterator(this, _impl.begin);
  }
  // 显式请求只读尾后位置。
  const_iterator cend() const {
    return const_iterator(this, _impl.end);
  }
};

// 容量为二次幂时，保留低位等价于对槽数取模。
template <typename T, typename Alloc>
inline size_t circular_buffer<T, Alloc>::mask(size_t idx) const {
  return idx & (_impl.capacity - 1);
}

// 相等的逻辑位置表示空，不能只比较映射后的槽号。
template <typename T, typename Alloc>
inline bool circular_buffer<T, Alloc>::empty() const {
  return _impl.begin == _impl.end;
}

// 无符号减法在队首前插回绕后仍能得到有效长度。
template <typename T, typename Alloc>
inline size_t circular_buffer<T, Alloc>::size() const {
  return _impl.end - _impl.begin;
}

// 返回物理容量，弹出元素不会自动缩容。
template <typename T, typename Alloc>
inline size_t circular_buffer<T, Alloc>::capacity() const {
  return _impl.capacity;
}

// 整体移动分配器与原始指针，无须逐包迁移。
template <typename T, typename Alloc>
inline circular_buffer<T, Alloc>::circular_buffer(circular_buffer&& x)
    : _impl(std::move(x._impl)) {
  // 清空源对象，避免其析构再次释放已移交的存储。
  x._impl = {};
}

// 遍历前缓存基址和掩码，逐个传出有效元素引用。
template <typename T, typename Alloc>
template <typename Func>
inline void circular_buffer<T, Alloc>::for_each(Func func) {
  auto s = _impl.storage;
  auto m = _impl.capacity - 1;
  // 用不等判断终点以容纳无符号游标回绕。
  for (auto i = _impl.begin; i != _impl.end; ++i) {
    func(s[i & m]);
  }
}

// 先结束有效对象的生命周期，再释放整块空间。
template <typename T, typename Alloc>
inline circular_buffer<T, Alloc>::~circular_buffer() {
  for_each([this] (T& obj) {
    _impl.destroy(&obj);
  });
  // 归还时传入原分配槽数而非当前元素数。
  _impl.deallocate(_impl.storage, _impl.capacity);
}

// 分两阶段迁移，复制失败时可保留旧队列。
template <typename T, typename Alloc>
void circular_buffer<T, Alloc>::expand() {
  // 从一个槽开始，每次翻倍以维持掩码寻址条件。
  auto new_cap = std::max<size_t>(_impl.capacity * 2, 1);
  // 先申请独立空间，尚未改变旧队列边界。
  auto new_storage = _impl.allocate(new_cap);
  auto p = new_storage;
  try {
    // 按出队顺序从新数组起点连续构造。
    for_each([this, &p] (T& obj) {
      // 无抛出移动会立即销毁源对象，其余类型先复制。
      transfer_pass1(_impl, &obj, p);
      // 仅在构造成功后推进，供异常路径确定已构造范围。
      p++;
    });
  } catch (...) {
    // 逆序销毁本次已成功构造的副本。
    while (p != new_storage) {
      _impl.destroy(--p);
    }
    // 释放新空间并把异常交还插入方。
    _impl.deallocate(new_storage, new_cap);
    throw;
  }
  // 全部迁移成功后从头重新配对源槽和目标槽。
  p = new_storage;
  for_each([this, &p] (T& obj) {
    // 复制路径此时销毁旧对象，移动路径无需再销毁。
    transfer_pass2(_impl, &obj, p++);
  });
  // 交换后局部变量持有待释放的旧地址和旧容量。
  std::swap(_impl.storage, new_storage);
  std::swap(_impl.capacity, new_cap);
  // 新布局从零开始，写指针差正好是原元素数。
  _impl.begin = 0;
  _impl.end = p - _impl.storage;
  // 旧对象均已销毁，可以归还旧数组。
  _impl.deallocate(new_storage, new_cap);
}

// 当前插入操作每次只增加一项，空间不足时扩一次即可。
template <typename T, typename Alloc>
inline void circular_buffer<T, Alloc>::maybe_expand(size_t nr) {
  // 恰好填满时还可复用最后一槽。
  if (_impl.end - _impl.begin + nr > _impl.capacity) {
    expand();
  }
}

// 复制前插先确保有空槽，再计算可能回绕的地址。
template <typename T, typename Alloc>
inline void circular_buffer<T, Alloc>::push_front(const T& data) {
  maybe_expand();
  auto p = &_impl.storage[mask(_impl.begin - 1)];
  // 成功构造后才更新队首，避免暴露未初始化对象。
  _impl.construct(p, data);
  --_impl.begin;
}

// 移动前插也要在扩容后重新定位首槽。
template <typename T, typename Alloc>
inline void circular_buffer<T, Alloc>::push_front(T&& data) {
  maybe_expand();
  auto p = &_impl.storage[mask(_impl.begin - 1)];
  // 接管资源后再发布新的起点。
  _impl.construct(p, std::move(data));
  --_impl.begin;
}

// 原位前插把构造参数直接转给分配器。
template <typename T, typename Alloc>
template <typename... Args>
inline void circular_buffer<T, Alloc>::emplace_front(Args&&... args) {
  maybe_expand();
  // 队首为零时前一格映射到物理末槽。
  auto p = &_impl.storage[mask(_impl.begin - 1)];
  _impl.construct(p, std::forward<Args>(args)...);
  // 构造完成才把新对象纳入有效区间。
  --_impl.begin;
}

// 复制尾插在预留空间后使用尾后空槽。
template <typename T, typename Alloc>
inline void circular_buffer<T, Alloc>::push_back(const T& data) {
  maybe_expand();
  auto p = &_impl.storage[mask(_impl.end)];
  // 复制成功才推进尾标。
  _impl.construct(p, data);
  ++_impl.end;
}

// 移动尾插允许报文携带的资源直接进入队列。
template <typename T, typename Alloc>
inline void circular_buffer<T, Alloc>::push_back(T&& data) {
  maybe_expand();
  // 扩容可能已重排元素，按最新尾标寻址。
  auto p = &_impl.storage[mask(_impl.end)];
  _impl.construct(p, std::move(data));
  // 移动完成后新项才可遍历。
  ++_impl.end;
}

// 尾部原位构造适用于直接排入连接与地址对。
template <typename T, typename Alloc>
template <typename... Args>
inline void circular_buffer<T, Alloc>::emplace_back(Args&&... args) {
  maybe_expand();
  // 取得扩容后的第一个空闲尾槽。
  auto p = &_impl.storage[mask(_impl.end)];
  _impl.construct(p, std::forward<Args>(args)...);
  // 只有完整构造的对象计入长度。
  ++_impl.end;
}

// 非空时把逻辑起点映射到首项。
template <typename T, typename Alloc>
inline T& circular_buffer<T, Alloc>::front() {
  return _impl.storage[mask(_impl.begin)];
}

// 尾标本身不存放末项，先退一格再取模。
template <typename T, typename Alloc>
inline T& circular_buffer<T, Alloc>::back() {
  return _impl.storage[mask(_impl.end - 1)];
}

// 销毁首项后推进起点，原引用随即失效。
template <typename T, typename Alloc>
inline void circular_buffer<T, Alloc>::pop_front() {
  _impl.destroy(&front());
  ++_impl.begin;
}

// 先按旧尾标销毁末项，再让该位置可复用。
template <typename T, typename Alloc>
inline void circular_buffer<T, Alloc>::pop_back() {
  _impl.destroy(&back());
  --_impl.end;
}

// 相对偏移先加队首，才能正确处理跨界访问。
template <typename T, typename Alloc>
inline T& circular_buffer<T, Alloc>::operator[](size_t idx) {
  return _impl.storage[mask(_impl.begin + idx)];
}

// 与普通下标使用同一映射，不检查目标槽的对象寿命。
template <typename T, typename Alloc>
inline T& circular_buffer<T, Alloc>::access_element_unsafe(size_t idx) {
  return _impl.storage[mask(_impl.begin + idx)];
}

#endif /* CEPH_CIRCULAR_BUFFER_HH_ */
