// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#ifndef CEPH_XLIST_H
#define CEPH_XLIST_H

#include <iterator>
#include <cstdlib>
#include <ostream>

#include "include/ceph_assert.h"

/*
 * xlist: intrusive doubly linked list.
 *
 * An object joins a list through an xlist<T>::item that it embeds and
 * constructs with a pointer to itself, e.g.
 *
 *   xlist<PG*>::item stat_queue_item;   // PG::PG(): stat_queue_item(this)
 *
 * The list links items in place and never allocates or owns them, so
 * push, pop and remove are O(1).
 *
 *   - An item is on at most one list at a time. push_front() or push_back()
 *     of an item that is already on a list, this one or another, first
 *     removes it from that list.
 *   - An item must be off its list when it is destroyed, and a list must be
 *     empty when it is destroyed; both are asserted. Call
 *     item::remove_myself() or clear() first.
 *   - Iterators are forward only and dereference to the T the item was
 *     constructed with. Removing the item under an iterator invalidates the
 *     iterator, so advance it before removing that item.
 *   - Copy only an empty list. A copy shares the original's items, but they
 *     still name the original as their list, so a non-empty copy can be
 *     neither cleared nor destroyed.
 */
// 用宿主内嵌的节点维护双向队列，跨线程变动需调用方同步。
template<typename T>
class xlist {
public:
  // 一个节点只记录一份归属，宿主需用不同成员才能同时挂多条链。
  class item {
  public:
    // 保存遍历时要返回的值，常见用法是传入宿主指针。
    item(T i) : _item(i) {}
    // 先摘链再析构，否则链表仍会指向即将失效的成员。
    ~item() { 
      ceph_assert(!is_on_list());
    }

    // 禁止复制和移动节点，邻居和队列端点依赖它的固定地址。
    item(const item& other) = delete;
    item(item&& other) = delete;
    const item& operator= (const item& right) = delete;
    item& operator= (item&& right) = delete;

    // 返回当前所属链表，游离节点返回空指针。
    xlist* get_list() { return _list; }
    // 仅查归属即可判断挂链状态，单节点的两个邻居也可能都为空。
    bool is_on_list() const { return _list ? true:false; }
    // 让所属链表统一更新端点与计数，返回是否实际摘链。
    bool remove_myself() {
      // 已挂链时由原表执行删除，并核对归属已清空。
      if (_list) {
	_list->remove(this);
	ceph_assert(_list == 0);
	return true;
      } else
	// 游离节点重复摘链不会改变计数。
	return false;
    }
    // 必须已在某条链上，才能沿用其归属移到队首。
    void move_to_front() {
      ceph_assert(_list);
      // 复用先摘后插路径，移动不改变最终长度。
      _list->push_front(this);
    }
    // 将仍在队列中的节点调到队尾。
    void move_to_back() {
      ceph_assert(_list);
      // 交给原表处理尾节点及单节点情况。
      _list->push_back(this);
    }

  private:
    friend xlist;
    // 保存入队前构造的值，摘链不会清除此值。
    T _item;
    // 首节点没有前驱，尾节点没有后继。
    item *_prev = nullptr, *_next = nullptr;
    // 保存所属队列地址，空值表示可直接入队。
    xlist *_list = nullptr;
  };

  // 容器的节点类型用于传递嵌入成员地址。
  typedef item* value_type;
  // 这里的引用别名同样传递节点指针。
  typedef item* const_reference;

private:
  // 两端直接指向业务节点，空表时同时为空。
  item *_front, *_back;
  // 记录当前挂链节点数，同表调序时先减后增。
  size_t _size;

public:
  // 只复制端点和计数，非空时节点仍指向原表，因此只能安全复制空表。
  xlist(const xlist& other) {
    _front = other._front;
    _back = other._back;
    _size = other._size;
  }

  // 初始化没有节点的队列。
  xlist() : _front(0), _back(0), _size(0) {}
  // 销毁前要求长度和两端指针都已恢复为空。
  ~xlist() { 
    ceph_assert(_size == 0);
    ceph_assert(_front == 0);
    ceph_assert(_back == 0);
  }

  // 返回维护的节点数，同时检查首指针与计数是否一致。
  size_t size() const {
    ceph_assert((bool)_front == (bool)_size);
    return _size;
  }
  // 用首指针判空，计数必须给出相同结论。
  bool empty() const { 
    ceph_assert((bool)_front == (bool)_size);
    return _front == 0; 
  }

  // 反复摘除当前首节点，只解除链接，不销毁宿主。
  void clear() {
    // 每次删除都会推进首指针，直到没有节点。
    while (_front)
      remove(_front);
    ceph_assert((bool)_front == (bool)_size);
  }

  // 在队首插入已有节点，需要时先从原队列移走。
  void push_front(item *i) {
    // 无论跨表迁移还是同表重排，都先扣除原表的计数。
    if (i->_list) 
      i->_list->remove(i);

    // 设置新归属，原首节点成为后继，新首没有前驱。
    i->_list = this;
    i->_next = _front;
    i->_prev = 0;
    // 非空时让原首节点反向指向新首。
    if (_front) 
      _front->_prev = i;
    else
      // 空表首次插入时，新首也就是新尾。
      _back = i;
    // 更新队首并把新节点计入本表。
    _front = i;
    _size++;
  }
  // 将节点放在已有队尾之后。
  void push_back(item *i) {
    // 先让旧表解除链接，避免留下指向新队列的邻居。
    if (i->_list) 
      i->_list->remove(i);

    // 记录本表归属，令新尾无后继并指向旧尾。
    i->_list = this;
    i->_next = 0;
    i->_prev = _back;
    // 原表尾存在时补上它的后继链接。
    if (_back) 
      _back->_next = i;
    else
      // 插入空表时还需设置首节点。
      _front = i;
    // 发布新的尾指针并增加长度。
    _back = i;
    _size++;
  }
  // 从本表摘下指定成员，保留其携带的业务值。
  void remove(item *i) {
    // 拒绝从错误的表删除，以免破坏两张表的计数。
    ceph_assert(i->_list == this);
    
    // 有前驱时让它越过待删节点。
    if (i->_prev)
      i->_prev->_next = i->_next;
    else
      // 没有前驱说明删除的是首项，由后继接任。
      _front = i->_next;
    // 有后继时将它的反向链接改到原前驱。
    if (i->_next)
      i->_next->_prev = i->_prev;
    else
      // 没有后继说明删除的是尾项，独占节点被删时两端都为空。
      _back = i->_prev;
    // 每次成功摘链只减少一次长度。
    _size--;

    // 清空归属和邻居，让节点可以再次入队。
    i->_list = 0;
    i->_next = i->_prev = 0;
    // 检查删除最后一项后首指针和计数同时归零。
    ceph_assert((bool)_front == (bool)_size);
  }

  // 取队首保存的值，调用方必须先排除空表。
  T front() { return static_cast<T>(_front->_item); }
  // 常量入口同样按值取出队首，不转移节点。
  const T front() const { return static_cast<const T>(_front->_item); }

  // 直接读取非空队列的尾值。
  T back() { return static_cast<T>(_back->_item); }
  // 常量尾访问也不会摘链或延长宿主寿命。
  const T back() const { return static_cast<const T>(_back->_item); }

  // 检查非空后移除队首，调用方若需其值必须提前保存。
  void pop_front() {
    ceph_assert(!empty());
    remove(_front);
  }
  // 检查非空后移除队尾，端点调整统一交给删除路径。
  void pop_back() {
    ceph_assert(!empty());
    remove(_back);
  }

  // 前向遍历只保存当前节点，删除当前项前必须先推进。
  class iterator {
  private:
    // 空指针表示已经越过尾项。
    item *cur;
  public:
    // 声明前向遍历类别及供迭代器特征查询的值类型。
    using iterator_category = std::forward_iterator_tag;
    using value_type = T;
    // 用有符号差值类型表示遍历距离。
    using difference_type = std::ptrdiff_t;
    // 指针和引用别名描述元素类型，实际解引用按值返回。
    using pointer = T*;
    using reference = T&;
    // 默认空指针对应结束位置。
    iterator(item *i = 0) : cur(i) {}
    // 取出宿主值，不暴露节点链接。
    T operator*() { return static_cast<T>(cur->_item); }
    // 沿当前项的实时后继前进，未缓存下一项。
    iterator& operator++() {
      // 到达末端或节点已被摘下时都不允许递增。
      ceph_assert(cur);
      ceph_assert(cur->_list);
      // 从尾节点前进会得到空指针。
      cur = cur->_next;
      return *this;
    }
    // 支持直接在循环条件中检测终点。
    bool end() const { return cur == 0; }
    // 按节点身份比较位置，无需比较携带的值。
    friend bool operator==(const iterator& lhs, const iterator& rhs) {
      return lhs.cur == rhs.cur;
    }
    // 两个不同节点即使保存相同值，位置也不同。
    friend bool operator!=(const iterator& lhs, const iterator& rhs) {
      return lhs.cur != rhs.cur;
    }
  };

  // 空队列从首指针开始就已到达末端。
  iterator begin() { return iterator(_front); }
  // 用空指针构造统一的尾后位置。
  iterator end() { return iterator(NULL); }

  // 常量队列也沿节点的后继链接单向遍历。
  class const_iterator {
  private:
    // 只借用当前节点，不阻止外部摘链。
    item *cur;
  public:
    // 为只读游标声明前向遍历类别和元素类型。
    using iterator_category = std::forward_iterator_tag;
    using value_type = T;
    // 遍历距离沿用有符号差值类型。
    using difference_type = std::ptrdiff_t;
    // 只读指针和引用别名约束元素本身。
    using pointer = const T*;
    using reference = const T&;

    // 未提供起始节点时直接表示结束。
    const_iterator(item *i = 0) : cur(i) {}
    // 按值返回当前元素，指针元素不会复制宿主对象。
    const T operator*() { return static_cast<const T>(cur->_item); }
    // 只读游标也依赖当前成员仍在链上。
    const_iterator& operator++() {
      // 先检查节点存在且仍有归属，再取后继。
      ceph_assert(cur);
      ceph_assert(cur->_list);
      cur = cur->_next;
      return *this;
    }
    // 空位置表示已走完整条链。
    bool end() const { return cur == 0; }
    // 相等取决于是否停在同一节点。
    friend bool operator==(const const_iterator& lhs,
                           const const_iterator& rhs) {
      return lhs.cur == rhs.cur;
    }
    // 只读遍历通过节点地址差异判断是否继续。
    friend bool operator!=(const const_iterator& lhs,
                           const const_iterator& rhs) {
      return lhs.cur != rhs.cur;
    }
  };

  // 常量队列从当前首项开始。
  const_iterator begin() const { return const_iterator(_front); }
  // 只读尾后位置同样不绑定具体队列。
  const_iterator end() const { return const_iterator(NULL); }

  friend std::ostream &operator<<(std::ostream &oss, const xlist<T> &list) {
    bool first = true;
    for (const auto &item : list) {
      if (!first) {
        oss << ", ";
      }
      oss << *item; /* item should be a pointer */
      first = false;
    }
    return oss;
  }
};


#endif
