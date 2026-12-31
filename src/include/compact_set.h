/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2015 Red Hat, Inc
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */
#ifndef CEPH_COMPACT_SET_H
#define CEPH_COMPACT_SET_H

#include "buffer.h"
#include "encoding.h"

#include <memory>
#include <set>

// 用可空指针表示空集合，避免每个宿主都常驻一棵空树。
template <class T, class Set>
class compact_set_base {
protected:
  // 独占底层集合，未分配时也可以查询和比较。
  std::unique_ptr<Set> set;
  // 为插入或解码准备底层集合。
  void alloc_internal() {
    // 已有集合时保留原对象，避免重复分配。
    if (!set)
      set.reset(new Set);
  }
  // 释放集合及其节点，依赖旧节点的游标失效。
  void free_internal() {
    set.reset();
  }
  // 在底层迭代器之外记录归属，以便空集合不必分配哨兵节点。
  template <class It>
  class iterator_base {
  private:
    // 借用外壳指针，比较和按位置删除时检查来源。
    const compact_set_base* set;
    // 集合存在时由该位置决定当前元素及遍历方向。
    It it;
    // 默认游标尚未关联任何集合。
    iterator_base() : set(0) { }
    // 未分配时只需外壳地址即可表示首尾边界。
    iterator_base(const compact_set_base* s) : set(s) { }
    // 已分配时一并保留底层位置。
    iterator_base(const compact_set_base* s, const It& i) : set(s), it(i) { }
    friend class compact_set_base;
  public:
    // 复制游标只复制归属和位置，不保活集合。
    iterator_base(const iterator_base& o) {
      set = o.set;
      it = o.it;
    }
    // 先比较归属，同一未分配集合的所有边界相等。
    bool operator==(const iterator_base& o) const {
      return (set == o.set) && (!set->set || it == o.it);
    }
    // 取相等判断的反值，空集合不会进入遍历。
    bool operator!=(const iterator_base& o) const {
      return !(*this == o);;
    }
    // 赋值路径与复制构造不同，下面的左值指向外壳内部的独占指针。
    iterator_base& operator=(const iterator_base& o) {
      set->set = o.set;
      // 底层位置单独从来源游标复制。
      it = o.it;
      return *this;
    }
    // 沿当前遍历方向就地前进。
    iterator_base& operator++() {
      ++it;
      return *this;
    }
    // 后置递增先保存旧位置再移动自身。
    iterator_base operator++(int) {
      iterator_base tmp = *this;
      ++it;
      return tmp;
    }
    // 向遍历方向的前一项回退，不能越过起点。
    iterator_base& operator--() {
      --it;
      return *this;
    }
    // 只读访问键，禁止原位改值破坏排序。
    const T& operator*() {
      return *it;
    }
  };
public:
  // 只读正向游标从比较器排在最前的元素开始。
  class const_iterator : public iterator_base<typename Set::const_iterator> {
    public:
      // 默认构造仅提供未绑定的占位对象。
      const_iterator() { }
      // 沿用基类保存的只读位置。
      const_iterator(const iterator_base<typename Set::const_iterator>& o)
	: iterator_base<typename Set::const_iterator>(o) { }
      // 未分配时以集合地址表示空范围。
      const_iterator(const compact_set_base* s) : iterator_base<typename Set::const_iterator>(s) { }
      // 将已有的底层常量位置绑定到外壳。
      const_iterator(const compact_set_base* s, const typename Set::const_iterator& i)
	: iterator_base<typename Set::const_iterator>(s, i) { }
  };
  // 非常量集合的正向位置可用于按迭代器删除。
  class iterator : public iterator_base<typename Set::iterator> {
    public:
      // 默认位置还不能用于删除。
      iterator() { }
      // 由基类位置恢复正向游标。
      iterator(const iterator_base<typename Set::iterator>& o)
	: iterator_base<typename Set::iterator>(o) { }
      // 空集合的起止位置都只携带外壳。
      iterator(compact_set_base* s) : iterator_base<typename Set::iterator>(s) { }
      // 包装底层查找或插入所得的位置。
      iterator(compact_set_base* s, const typename Set::iterator& i)
	: iterator_base<typename Set::iterator>(s, i) { }
      // 转换入口尝试沿用原归属和位置构造只读游标。
      operator const_iterator() const {
	return const_iterator(this->set, this->it);
      }
  };
  // 常量集合按相反的键序遍历。
  class const_reverse_iterator : public iterator_base<typename Set::const_reverse_iterator> {
    public:
      // 默认反向位置尚未绑定集合。
      const_reverse_iterator() { }
      // 从基类保留反向迭代状态。
      const_reverse_iterator(const iterator_base<typename Set::const_reverse_iterator>& o)
	: iterator_base<typename Set::const_reverse_iterator>(o) { }
      // 空的只读逆序范围只记录归属。
      const_reverse_iterator(const compact_set_base* s) : iterator_base<typename Set::const_reverse_iterator>(s) { }
      // 绑定集合及其底层只读反向位置。
      const_reverse_iterator(const compact_set_base* s, const typename Set::const_reverse_iterator& i)
	: iterator_base<typename Set::const_reverse_iterator>(s, i) { }
  };
  // 反向游标递增时向排序靠前的元素移动。
  class reverse_iterator : public iterator_base<typename Set::reverse_iterator> {
    public:
      // 默认位置不指向具体元素。
      reverse_iterator() { }
      // 从反向基类位置创建外层游标。
      reverse_iterator(const iterator_base<typename Set::reverse_iterator>& o)
	: iterator_base<typename Set::reverse_iterator>(o) { }
      // 空集合不需要构造底层反向边界。
      reverse_iterator(compact_set_base* s) : iterator_base<typename Set::reverse_iterator>(s) { }
      // 保存所属集合与反向位置。
      reverse_iterator(compact_set_base* s, const typename Set::reverse_iterator& i)
	: iterator_base<typename Set::reverse_iterator>(s, i) { }
      // 此转换声明的目标是正向只读游标，传入的仍是反向位置。
      operator const_iterator() const {
	return const_iterator(this->set, this->it);
      }
  };

  // 初始集合为空，无需堆分配。
  compact_set_base() {}
  // 复制已有集合时建立独立节点。
  compact_set_base(const compact_set_base& o) {
    // 源未分配时目标也保持未分配。
    if (o.set) {
      alloc_internal();
      // 将源元素复制到目标自己的集合中。
      *set = *o.set;
    }
  }
  // 析构时由独占指针回收剩余存储。
  ~compact_set_base() {}


  // 空指针或底层无元素都视为空。
  bool empty() const {
    return !set || set->empty();
  }
  // 未分配时元素数为零。
  size_t size() const {
    return set ? set->size() : 0;
  }
  // 两个逻辑空集相等，其余情况比较底层内容。
  bool operator==(const compact_set_base& o) const {
    return (empty() && o.empty()) || (set && o.set && *set == *o.set);
  }
  // 不等判断同样忽略空集的分配差异。
  bool operator!=(const compact_set_base& o) const {
    return !(*this == o);
  }
  // 统计等价元素，未分配时直接返回零。
  size_t count(const T& t) const {
    return set ? set->count(t) : 0;
  }
  // 删除当前节点并给出下一次遍历的位置。
  iterator erase (iterator p) {
    // 只有存在底层集合时才能使用节点位置。
    if (set) {
      // 先排除来自其他集合的游标。
      ceph_assert(this == p.set);
      // 由底层删除操作确定后继。
      auto it = set->erase(p.it);
      // 最后一个元素被删除后释放整棵树。
      if (set->empty()) {
        free_internal();
        // 原尾位置已失效，改用外壳表示空集的末端。
        return iterator(this);
      } else {
        // 仍有元素时可继续使用底层返回的后继。
        return iterator(this, it);
      }
    } else {
      // 未分配时没有节点可删，直接返回空边界。
      return iterator(this);
    }
  }
  // 按值移除等价元素并返回实际删除数量。
  size_t erase (const T& t) {
    // 未分配时直接报告没有删除。
    if (!set)
      return 0;
    // 在可能销毁集合前保存计数。
    size_t r = set->erase(t);
    // 一旦清空就归还底层对象。
    if (set->empty())
      free_internal();
    return r;
  }
  // 清空同时回收集合本身的内存。
  void clear() {
    free_internal();
  }
  // 交换底层所有权，已有游标记录的外壳不会自动改变。
  void swap(compact_set_base& o) {
    set.swap(o.set);
  }
  // 按源集合状态替换目标内容。
  compact_set_base& operator=(const compact_set_base& o) {
    // 源已分配时先保证目标有独立存储。
    if (o.set) {
      alloc_internal();
      // 复制元素，不共享树节点。
      *set = *o.set;
    } else
      // 源未分配则释放目标原有集合。
      free_internal();
    return *this;
  }
  // 返回元素位置及是否新插入，重复值不会新增节点。
  std::pair<iterator,bool> insert(const T& t) {
    // 首次写入才构造集合。
    alloc_internal();
    // 由底层比较器决定是否已有等价元素。
    std::pair<typename Set::iterator,bool> r = set->insert(t);
    // 包装位置时保留原始插入标志。
    return std::make_pair(iterator(this, r.first), r.second);
  }
  // 将构造参数直接转交底层集合。
  template <class... Args>
  std::pair<iterator,bool> emplace ( Args&&... args ) {
    // 原位构造同样需要先建立底层存储。
    alloc_internal();
    auto em = set->emplace(std::forward<Args>(args)...);
    // 即使没有插入，也把已存在元素的位置返回给调用方。
    return std::pair<iterator,bool>(iterator(this, em.first), em.second);
  }

  // 返回键序首项，未分配时与尾位置相同。
  iterator begin() {
   if (!set)
     return iterator(this);
   return iterator(this, set->begin());
  }
  // 尾后位置只用来判定遍历结束。
  iterator end() {
   if (!set)
     return iterator(this);
   return iterator(this, set->end());
  }
  // 逆序从排序末项开始，空集没有可访问项。
  reverse_iterator rbegin() {
   if (!set)
     return reverse_iterator(this);
   return reverse_iterator(this, set->rbegin());
  }
  // 逆序越过首项时到达此边界。
  reverse_iterator rend() {
   if (!set)
     return reverse_iterator(this);
   return reverse_iterator(this, set->rend());
  }
  // 精确查找不会分配空树，未命中返回末端。
  iterator find(const T& t) {
    if (!set)
      return iterator(this);
    return iterator(this, set->find(t));
  }
  // 找到首个不小于目标的元素，没有则返回末端。
  iterator lower_bound(const T& t) {
    if (!set)
      return iterator(this);
    return iterator(this, set->lower_bound(t));
  }
  // 找到首个严格大于目标的元素，跳过等价值。
  iterator upper_bound(const T& t) {
    if (!set)
      return iterator(this);
    return iterator(this, set->upper_bound(t));
  }
  // 只读首位置在未分配时直接表示空范围。
  const_iterator begin() const {
   if (!set)
     return const_iterator(this);
   return const_iterator(this, set->begin());
  }
  // 常量集合的尾位置也保留外壳归属。
  const_iterator end() const {
   if (!set)
     return const_iterator(this);
   return const_iterator(this, set->end());
  }
  // 从只读末项开始逆序访问，空集直接结束。
  const_reverse_iterator rbegin() const {
   if (!set)
     return const_reverse_iterator(this);
   return const_reverse_iterator(this, set->rbegin());
  }
  // 给只读反向遍历提供停止位置。
  const_reverse_iterator rend() const {
   if (!set)
     return const_reverse_iterator(this);
   return const_reverse_iterator(this, set->rend());
  }
  // 只读查找在空集上与未命中结果一致。
  const_iterator find(const T& t) const {
    if (!set)
      return const_iterator(this);
    return const_iterator(this, set->find(t));
  }
  // 只读下界包含与目标等价的元素。
  const_iterator lower_bound(const T& t) const {
    if (!set)
      return const_iterator(this);
    return const_iterator(this, set->lower_bound(t));
  }
  // 只读上界排除与目标等价的元素。
  const_iterator upper_bound(const T& t) const {
    if (!set)
      return const_iterator(this);
    return const_iterator(this, set->upper_bound(t));
  }
  // 使用与普通集合相同的计数和元素布局。
  void encode(ceph::buffer::list &bl) const {
    using ceph::encode;
    // 已分配时交给底层集合编码器按键序输出。
    if (set)
      encode(*set, bl);
    else
      // 空指针只需写一个三十二位零计数。
      encode((uint32_t)0, bl);
  }
  // 先消费计数，再按需分配集合接收元素。
  void decode(ceph::buffer::list::const_iterator& p) {
    using ceph::decode;
    uint32_t n;
    // 数量表示编码元素个数，不能当作字节长度。
    decode(n, p);
    // 非零数量才需要底层容器。
    if (n > 0) {
      alloc_internal();
      // 从首元素开始逐项解码插入，重复值仍消费输入位置。
      ceph::decode_nohead(n, *set, p);
    } else
      // 零计数替换原集合并释放存储。
      free_internal();
  }
};

// 让通用编码入口复用成员函数对空集的处理。
template<class T, class Set>
inline void encode(const compact_set_base<T, Set>& m, ceph::buffer::list& bl) {
  m.encode(bl);
}
// 解码时与外层共享读取位置，继续消费当前字段。
template<class T, class Set>
inline void decode(compact_set_base<T, Set>& m, ceph::buffer::list::const_iterator& p) {
  m.decode(p);
}

// 底层有序集合按比较器判重，分配器可由宿主指定。
template <class T, class Compare = std::less<T>, class Alloc = std::allocator<T> >
class compact_set : public compact_set_base<T, std::set<T, Compare, Alloc> > {
};

template <class T, class Compare = std::less<T>, class Alloc = std::allocator<T> >
inline std::ostream& operator<<(std::ostream& out, const compact_set<T,Compare,Alloc>& s)
{
  bool first = true;
  for (auto &v : s) {
    if (!first)
      out << ",";
    out << v;
    first = false;
  }
  return out;
}
#endif
