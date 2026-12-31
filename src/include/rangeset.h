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


#ifndef CEPH_RANGESET_H
#define CEPH_RANGESET_H

/*
 *
 * my first container with iterator!   it's pretty ugly.
 *
 */

#include <map>

//typedef int T;

// 以闭区间压缩连续值，查找依赖起点有序且区间互不重叠。
template <class T>
struct _rangeset_base {
  // 每项的键是起点，值是包含在集合中的最后一个位置。
  map<T,T> ranges;  // pair(first,last) (inclusive, e.g. [first,last])
                    
  // 内部游标一次指向整个区间。
  typedef typename map<T,T>::iterator mapit;

  // get iterator for range including val.  or ranges.end().
  // 尝试定位覆盖给定值的区间，未命中用尾后位置表示。
  mapit get_range_for(T val) {
    // 先找首个起点不小于目标值的区间。
    mapit it = ranges.lower_bound(val);
    // 没有这样的起点时，只有最后一段可能覆盖目标值。
    if (it == ranges.end()) {
      // search backwards
      // 从反向起点检查最大起点对应的区间。
      typename map<T,T>::reverse_iterator it = ranges.rbegin();
      // 空表没有可供检查的末段。
      if (it == ranges.rend()) return ranges.end();
      // 两端都包含在内，命中后按起点取回正向位置。
      if (it->first <= val && it->second >= val)
        return ranges.find(it->first);
      // 超过末段右端点即未命中。
      return ranges.end();
    } else {
      // 此处的返回表达式跨行包含后置递减，命中首项时递减会越过起点。
      if (it->first == val) return 
      it--;
      // 起点不相等时上面的递减不会执行，此处仍检查下界项，可能漏掉前一区间。
      if (it->first <= val && it->second >= val)
        return it;
      return ranges.end();
    }
  }

};


// 把区间逐值展开，当前位置同时依赖区间游标和段内数值。
template <class T>
class rangeset_iterator
{
    // 以输入迭代器类别描述逐值读取。
    using iterator_category = std::input_iterator_tag;
    // 单次解引用面向区间中的一个值。
    using value_type = T;
    // 用有符号差值类型表示距离。
    using difference_type = std::ptrdiff_t;
    // 指针和引用类型对应段内游标保存的值。
    using pointer = T*;
    using reference = T&;

  //typedef typename map<T,T>::iterator mapit;

  // 这里保存区间表副本，和构造时传入的原表是两个容器。
  map<T,T> ranges;
  // 复制来的位置仍属于原表，不会随表副本重新定位。
  typename map<T,T>::iterator it;
  // 记录当前段内的单个值，构造尾位置时未从区间赋值。
  T current;

public:
  // cons
  // 默认构造没有选择起始段。
  rangeset_iterator() {}

  // 用调用方给出的原表位置初始化逐值遍历状态。
  rangeset_iterator(typename map<T,T>::iterator& it, map<T,T>& ranges) {
    // 复制整张区间表会产生独立的节点和尾位置。
    this->ranges = ranges;
    // 直接复制原表迭代器，使用期间原表仍须存活。
    this->it = it;
    // 尾后位置没有起点，只有实际区间才初始化当前值。
    if (this->it != ranges.end())
      current = it->first;
  }

  // 同一段内还需比较当前值，尾位置也会进入此比较。
  bool operator==(rangeset_iterator<T> rit) {
    return (it == rit.it && rit.current == current);
  }
  // 区间不同时短路，区间相同时再比较段内位置。
  bool operator!=(rangeset_iterator<T> rit) {
    return (it != rit.it) || (rit.current != current);
  }
  
  // 返回游标自身保存的值的引用，修改它不会改写区间端点。
  T& operator*() {
    return current;
  }

  // 该后置递增返回推进后的游标，并未保存旧位置。
  rangeset_iterator<T> operator++(int) {
    // 未到闭区间右端点时只移动段内数值。
    if (current < it->second)
      current++;
    else {
      // 当前段已经读完，切换到下一个区间。
      it++;
      // 此处比较原表位置和副本末端，不能可靠判定原表是否结束。
      if (it != ranges.end())
        // 若还有下一段，从它的左端点重新开始。
        current = it->first;
    }
    
    return *this;
  }
};


// 按区间保存离散值，插入和删除分别维护区间边界与元素总数。
template <class T>
class rangeset
{
  // 内部修改针对整段，区别于对外逐值遍历。
  typedef typename map<T,T>::iterator map_iterator;

  // 持有按起点索引的区间及其查找逻辑。
  _rangeset_base<T> theset;
  // 记录各闭区间所含的元素总量，合并区间时只增加新值的数量。
  inodeno_t _size;

public:
  // 空表初始没有任何元素。
  rangeset() { _size = 0; }
  // 对外迭代器按单个值而非整段访问。
  typedef rangeset_iterator<T> iterator;

  // 取首段位置初始化逐值游标。
  iterator begin() {
    map_iterator it = theset.ranges.begin();
    return iterator(it, theset.ranges);
  }

  // 以原表的尾后位置构造结束游标。
  iterator end() {
    map_iterator it = theset.ranges.end();
    return iterator(it, theset.ranges);
  }

  // 直接从首段开始遍历，无需逐个展开段内元素。
  map_iterator map_begin() {
    return theset.ranges.begin();
  }
  // 区间遍历的结束位置属于原表。
  map_iterator map_end() {
    return theset.ranges.end();
  }
  // 返回存储的区间条数，长区间也只算一条。
  int map_size() {
    return theset.ranges.size();
  }

  // 直接装入闭区间，调用方须保证端点有序、起点唯一且无重叠。
  void map_insert(T v1, T v2) {
    // 此路径不检查插入是否成功，也不合并相邻区间。
    theset.ranges.insert(pair<T,T>(v1,v2));
    // 两个端点都计入总数，重复起点也会执行这次累加。
    _size += v2 - v1+1;
  }


  // ...
  // 成员判断完全依赖区间查找结果。
  bool contains(T val) {
    // 查找返回尾后位置时直接判为不存在。
    if (theset.get_range_for(val) == theset.ranges.end()) return false;
    // 命中时再检查区间表和元素计数的非空约束。
    ceph_assert(!empty());
    return true;
  }
  
  // 插入一个尚不存在的值，按左右邻居决定如何扩展区间。
  void insert(T val) {
    // 重复插入会破坏元素计数，先断言查找未命中。
    ceph_assert(!contains(val));

    // 查找紧邻的前一个值，边界输入需留意减一的表示范围。
    map_iterator left = theset.get_range_for(val-1);
    // 查找紧邻的后一个值，同样要求加一可表示。
    map_iterator right = theset.get_range_for(val+1);

    // 两侧都命中时，新值恰好填补两段之间的单点空隙。
    if (left != theset.ranges.end() &&
        right != theset.ranges.end()) {
      // join!
      // 先把右段末端接到左段，再移除多余的右段记录。
      left->second = right->second;
      theset.ranges.erase(right);
      // 两段原有元素已经计数，本次只增加一个值。
      _size++;
      return;
    }

    // 仅左侧命中时可以保持原键不变。
    if (left != theset.ranges.end()) {
      // add to left range
      // 把左段右端点向后延伸到新值。
      left->second = val;
      _size++;
      return;
    }

    // 仅右侧命中时需要更换作为键的起点。
    if (right != theset.ranges.end()) {
      // add to right range
      // 先用新起点和原右端点建立替代区间。
      theset.ranges.insert(pair<T,T>(val, right->second));
      // 再按旧起点移除原右段，元素总量只增加一。
      theset.ranges.erase(val+1);
      _size++;
      return;
    }

    // new range
    // 两侧都未命中时用相同的左右端点表示单个值。
    theset.ranges.insert(pair<T,T>(val,val));
    _size++;
    return;
  }

  // 此入口递归调用自身，没有读取维护中的元素计数。
  unsigned size() {
    return size();
  }

  // 根据区间表判空，同时检查元素计数是否与之相符。
  bool empty() {
    // 没有区间时计数必须为零。
    if (theset.ranges.empty()) {
      ceph_assert(_size == 0);
      return true;
    }
    // 至少存在一段时要求总量为正。
    ceph_assert(_size>0);
    return false;
  }

  
  // 最小元素就是按键排序的第一段起点。
  T first() {
    // 空集合没有可以读取的首段。
    ceph_assert(!empty());
    map_iterator it = theset.ranges.begin();
    return it->first;
  }
  
  // 删除一个已有值，根据它在闭区间中的位置选择缩段或拆段。
  void erase(T val) {
    // 只有查找能定位到原区间时才能继续。
    ceph_assert(contains(val));
    map_iterator it = theset.get_range_for(val);
    // 修改端点前确认位置不是尾后哨兵。
    ceph_assert(it != theset.ranges.end());
    
    // entire range
    // 左右端点相同且都等于目标时整段消失。
    if (val == it->first && val == it->second) {
      // 删除唯一元素所在的节点，计数减一后结束。
      theset.ranges.erase(it);
      _size--;
      return;
    }

    // beginning
    // 删除非单点段的起点需要重建键。
    if (val == it->first) {
      // 先保留剩余部分，新起点跳过被删值。
      theset.ranges.insert(pair<T,T>(val+1, it->second));
      // 移除旧起点对应的记录，原右端点已保存在新段中。
      theset.ranges.erase(it);
      _size--;
      return;      
    }

    // end
    // 删除右端点无需改变作为键的左端点。
    if (val == it->second) {
      // 闭区间的新末值是被删值的前一个值。
      it->second = val-1;
      _size--;
      return;
    }

    // middle split
    // 中间拆分时原起点仍被占用，映射会拒绝这次同键插入。
    theset.ranges.insert(pair<T,T>(it->first, val-1));
    // 右半段使用新的起点，保留原来的右端点。
    theset.ranges.insert(pair<T,T>(val+1, it->second));
    // 擦除原段后左半段也会丢失，而下方计数只扣了一个值。
    theset.ranges.erase(it);
    _size--;
    return;
  }

  void dump() {
    for (typename map<T,T>::iterator it = theset.ranges.begin();
         it != theset.ranges.end();
         it++) {
      cout << " " << it->first << "-" << it->second << endl;
    }
  }

};


#endif
