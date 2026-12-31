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

#ifndef CEPH_ELIST_H
#define CEPH_ELIST_H

#include <cstddef> // for size_t

#include "include/ceph_assert.h"

/*
 * elist: embedded list.
 *
 * requirements:
 *   - elist<T>::item be embedded in the parent class
 *   - items are _always_ added to the list via the same elist<T>::item at the same
 *     fixed offset in the class.
 *   - begin(), front(), back() methods take the member offset as an argument for traversal.
 *
 */

// 用成员相对宿主起点的字节偏移还原宿主地址，同一链表必须使用同一成员。
#define member_offset(cls, member) ((size_t)(&((cls*)1)->member) - 1)

// 以内嵌节点组成带哨兵的双向环，链表不持有宿主的所有权。
template<typename T>
class elist {
public:
  // 每个嵌入成员各自承担一条链上的连接关系。
  struct item {
    // 前后指针都指向自身时表示游离，哨兵也用此状态表示空表。
    item *_prev, *_next;
    
    // 构造参数不保存宿主地址，初始节点只连接自己。
    item(T i=0) : _prev(this), _next(this) {}
    // 宿主销毁前必须先摘链，避免相邻节点保留悬空地址。
    ~item() { 
      ceph_assert(!is_on_list());
    }

    // 复制或赋值会破坏相邻节点对固定地址的引用。
    item(const item& other) = delete;
    const item& operator= (const item& right) = delete;

    
    // 前驱回指自身就表示没有其他节点与它相连。
    bool empty() const { return _prev == this; }
    // 通过自环状态判断是否挂链，无需保存所属链表。
    bool is_on_list() const { return !empty(); }
    // 对普通节点而言，独占一条链时前后邻居都是哨兵。
    bool is_singular() const {
      return is_on_list() && _prev == _next;
    }

    // 直接借助两侧邻居摘链，返回本次是否真的移除。
    bool remove_myself() {
      // 后继为自身时已经游离，前驱也必须指回自身。
      if (_next == this) {
	ceph_assert(_prev == this);
	return false;
      }
      // 让两侧邻居绕过当前节点重新互连。
      _next->_prev = _prev;
      _prev->_next = _next;
      // 恢复自环，节点可立即加入另一条链。
      _prev = _next = this;
      return true;
    }

    // 把游离节点插入当前节点和原后继之间。
    void insert_after(item *other) {
      // 已经挂链的节点必须先从原位置摘除。
      ceph_assert(other->empty());
      // 在覆盖原后继指针前记下新节点的两侧邻居。
      other->_prev = this;
      other->_next = _next;
      // 先修正原后继的反向链接，再接上当前节点。
      _next->_prev = other;
      _next = other;
    }
    // 把游离节点插入原前驱与当前节点之间。
    void insert_before(item *other) {
      // 禁止直接覆盖仍在使用的链接。
      ceph_assert(other->empty());
      // 先为新节点保存当前节点和原前驱。
      other->_next = this;
      other->_prev = _prev;
      // 接通原前驱的正向链接和当前节点的反向链接。
      _prev->_next = other;
      _prev = other;
    }

    // 从内嵌成员反推出宿主指针，不能用于哨兵。
    T get_item(size_t offset) {
      // 零用于表示未指定偏移，不能在这里作为有效值。
      ceph_assert(offset);
      // 按字节回退成员偏移，避免按节点大小缩放距离。
      return (T)(((char *)this) - offset); 
    }
  };

private:
  // 哨兵连接首尾，空表时前后都指向哨兵自身。
  item _head;
  // 记录宿主内所选链表成员的默认字节偏移。
  size_t item_offset;

public:
  // 拷贝构造和赋值仅有声明，不能按值复制这组环形链接。
  elist(const elist& other);
  const elist& operator=(const elist& other);

  // 建立空环并记住以后还原宿主所需的偏移。
  elist(size_t o) : _head(NULL), item_offset(o) {}
  // 析构不接管宿主，调用方必须先移除所有节点。
  ~elist() { 
    ceph_assert(_head.empty());
  }

  // 哨兵恢复自环即表示链表为空。
  bool empty() const {
    return _head.empty();
  }

  // 逐个摘下首节点，使所有嵌入成员重新可用。
  void clear() {
    while (!_head.empty())
      pop_front();
  }

  // 把指定成员移到表头，同一个成员不能同时属于两条链。
  void push_front(item *i) {
    // 已挂链时先接回原邻居，兼容同表调序和跨表迁移。
    if (!i->empty()) 
      i->remove_myself();
    // 哨兵之后就是首位置。
    _head.insert_after(i);
  }
  // 将指定成员移到表尾，例如把脏节点迁到新的日志段。
  void push_back(item *i) {
    // 重复入队前先从旧位置摘下，避免一个成员链接两次。
    if (!i->empty()) 
      i->remove_myself();
    // 在哨兵之前接入新尾节点。
    _head.insert_before(i);
  }

  // 取首节点的宿主，可用非零参数覆盖默认偏移。
  T front(size_t o=0) {
    // 空表的后继是哨兵，不能反推为业务对象。
    ceph_assert(!_head.empty());
    return _head._next->get_item(o ? o : item_offset);
  }
  // 用指定或默认偏移从尾节点找到宿主。
  T back(size_t o=0) {
    // 先排除尾指针仍指向哨兵的情况。
    ceph_assert(!_head.empty());
    return _head._prev->get_item(o ? o : item_offset);
  }

  // 非空时摘下首节点，宿主仍由外部管理。
  void pop_front() {
    ceph_assert(!empty());
    _head._next->remove_myself();
  }
  // 非空时摘下尾节点，单节点表会恢复为空环。
  void pop_back() {
    ceph_assert(!empty());
    _head._prev->remove_myself();
  }

  // 从头依次摘链，直到哨兵重新自连。
  void clear_list() {
    while (!empty())
      pop_front();
  }

  // 三种遍历策略决定递增时从当前链接还是缓存取后继。
  enum mode_t {
    MAGIC, CURRENT, CACHE_NEXT
  };

  // 保存哨兵和遍历位置，节点变动时按选定策略推进。
  class iterator {
  private:
    // 用哨兵地址识别一轮遍历的终点。
    item *head;
    // 保存当前节点和上次定位时看到的下一节点。
    item *cur, *next;
    // 解引用时按这个字节偏移还原宿主。
    size_t item_offset;
    // 控制递增能否继续访问当前节点。
    mode_t mode;
  public:
    // 从哨兵后开始，同时预读后继，空表会直接停在哨兵。
    iterator(item *h, size_t o, mode_t m) :
      head(h), cur(h->_next), next(cur->_next), item_offset(o),
      mode(m) {
      // 使用游标前必须已选定有效的成员偏移。
      ceph_assert(item_offset > 0);
    }
    // 仅在尚未到达哨兵时解引用。
    T operator*() {
      return cur->get_item(item_offset);
    }
    // 递增后重新缓存下一跳，调用方须保证所用节点仍然存活。
    iterator& operator++() {
      // 不允许从空指针或已到达的哨兵继续前进。
      ceph_assert(cur);
      ceph_assert(cur != head);
      // 自动模式需要检查当前节点，即使已摘链也不能提前销毁它。
      if (mode == MAGIC) {
	// if 'cur' appears to be valid, use that.  otherwise,
	// use cached 'next'.
	// this is a bit magic, and probably a bad idea... :/
	// 已恢复自环时只能从之前缓存的后继继续。
	if (cur->empty())
	  cur = next;
	else
	  // 仍在链上时采用实时链接，能看到后继的变化。
	  cur = cur->_next;
      // 实时模式要求当前节点仍在原链上。
      } else if (mode == CURRENT)
	cur = cur->_next;
      // 缓存模式不再读取当前节点，但要求预存后继仍有效。
      else if (mode == CACHE_NEXT)
	cur = next;
      else
	// 未知策略无法确定下一位置，直接终止。
	ceph_abort();
      // 为下一轮可能发生的摘链提前保存后继。
      next = cur->_next;
      return *this;
    }
    // 重新遇到哨兵即结束，不能再取宿主。
    bool end() const {
      return cur == head;
    }
  };

  // 默认策略允许当前成员已摘链但仍可读取。
  iterator begin(size_t o=0) {
    return iterator(&_head, o ? o : item_offset, MAGIC);
  }
  // 需要跟随当前节点最新链接时使用，零偏移沿用表内设置。
  iterator begin_use_current(size_t o=0) {
    return iterator(&_head, o ? o : item_offset, CURRENT);
  }
  // 循环体可能销毁当前宿主时，先缓存下一节点再交给调用方。
  iterator begin_cache_next(size_t o=0) {
    return iterator(&_head, o ? o : item_offset, CACHE_NEXT);
  }
};


#endif
