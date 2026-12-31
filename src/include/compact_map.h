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
#ifndef CEPH_COMPACT_MAP_H
#define CEPH_COMPACT_MAP_H

#include "buffer.h"
#include "encoding.h"

#include <map>
#include <memory>

#include "include/encoding.h"

// 空映射只保留一个指针，首次写入时才构造底层有序容器。
template <class Key, class T, class Map>
class compact_map_base {
protected:
  // 独占底层映射，空指针也表示逻辑上的空表。
  std::unique_ptr<Map> map;
  // 为写入准备底层对象，已有表可直接复用。
  void alloc_internal() {
    // 仅在尚未分配时构造，避免丢失已有条目。
    if (!map)
      map.reset(new Map);
  }
  // 清除全部节点并释放容器本身，原迭代位置随之失效。
  void free_internal() {
    map.reset();
  }
  // 只读位置同时记录外壳和底层迭代器，以表示未分配的空范围。
  template <class It>
  class const_iterator_base {
    // 借用外壳地址，用于区分不同映射的边界。
    const compact_map_base *map;
    // 底层表存在时才用这个位置比较或访问元素。
    It it;
    // 默认构造尚未绑定容器，不能直接解引用。
    const_iterator_base() : map(0) { }
    // 只有外壳地址就能表示未分配表的首尾。
    const_iterator_base(const compact_map_base* m) : map(m) { }
    // 已分配时同时保存底层位置和归属。
    const_iterator_base(const compact_map_base *m, const It& i) : map(m), it(i) { }
    friend class compact_map_base;
    friend class iterator_base;
  public:
    // 复制位置不会复制节点，也不延长表的寿命。
    const_iterator_base(const const_iterator_base& o) {
      map = o.map;
      it = o.it;
    }
    // 先确认来自同一外壳，未分配时其首尾自然相等。
    bool operator==(const const_iterator_base& o) const {
      return (map == o.map) && (!map->map || it == o.it);
    }
    // 复用相等判断对空表的特殊处理。
    bool operator!=(const const_iterator_base& o) const {
      return !(*this == o);;
    }
    // 赋值时同步更新所属外壳与底层位置。
    const_iterator_base& operator=(const const_iterator_base& o) {
      map = o.map;
      it = o.it;
      return *this;
    }
    // 按底层迭代方向前进，要求当前位置尚未到末尾。
    const_iterator_base& operator++() {
      ++it;
      return *this;
    }
    // 在存在前一项时沿相反方向移动。
    const_iterator_base& operator--() {
      --it;
      return *this;
    }
    // 借用节点内的只读键值对。
    const std::pair<const Key,T>& operator*() {
      return *it;
    }
    // 直接指向底层条目，避免复制值。
    const std::pair<const Key,T>* operator->() {
      return it.operator->();
    }
  };
  // 可写迭代器允许更新映射值，同时保持键不可变。
  template <class It>
  class iterator_base {
  private:
    // 记录外壳身份，删除时据此检查归属。
    const compact_map_base* map;
    // 由模板实参决定沿正序还是逆序移动。
    It it;
    // 未绑定的默认位置没有可访问节点。
    iterator_base() : map(0) { }
    // 无底层表时只需记录外壳。
    iterator_base(compact_map_base* m) : map(m) { }
    // 包装已有表中的位置，包括其尾后位置。
    iterator_base(compact_map_base* m, const It& i) : map(m), it(i) { }
    friend class compact_map_base;
  public:
    // 复制游标仍指向原表的同一位置。
    iterator_base(const iterator_base& o) {
      map = o.map;
      it = o.it;
    }
    // 外壳相同才检查表是否存在及底层位置是否相等。
    bool operator==(const iterator_base& o) const {
      return (map == o.map) && (!map->map || it == o.it);
    }
    // 未分配的同一张表没有两个不同位置。
    bool operator!=(const iterator_base& o) const {
      return !(*this == o);;
    }
    // 将位置与归属成对替换，供后续定位删除。
    iterator_base& operator=(const iterator_base& o) {
      map = o.map;
      it = o.it;
      return *this;
    }
    // 原地前进并返回更新后的游标。
    iterator_base& operator++() {
      ++it;
      return *this;
    }
    // 后置递增保留移动前的位置给调用方。
    iterator_base operator++(int) {
      iterator_base tmp = *this;
      ++it;
      return tmp;
    }
    // 沿底层迭代方向回退一项。
    iterator_base& operator--() {
      --it;
      return *this;
    }
    // 返回节点引用，只能修改其中的值。
    std::pair<const Key,T>& operator*() {
      return *it;
    }
    // 通过指针访问原节点，删除后不可继续使用。
    std::pair<const Key,T>* operator->() {
      return it.operator->();
    }
    // 构造相同底层迭代类型的只读视图。
    operator const_iterator_base<It>() const {
      return const_iterator_base<It>(map, it);
    }
  };

public:
  // 正向遍历时可就地更新值。
  class iterator : public iterator_base<typename Map::iterator> {
    public:
      // 默认位置尚未关联表。
      iterator() { }
      // 从正向基类位置保留归属和游标。
      iterator(const iterator_base<typename Map::iterator>& o)
	: iterator_base<typename Map::iterator>(o) { }
      // 用所属表表示尚未分配时的边界。
      iterator(compact_map_base* m) : iterator_base<typename Map::iterator>(m) { }
      // 将底层正向位置交给外层调用方。
      iterator(compact_map_base* m, const typename Map::iterator& i)
	: iterator_base<typename Map::iterator>(m, i) { }
  };
  // 常量映射提供只读的正向遍历。
  class const_iterator : public const_iterator_base<typename Map::const_iterator> {
    public:
      // 先构造占位游标，使用前需要绑定。
      const_iterator() { }
      // 从给定的基类位置构造只读包装。
      const_iterator(const iterator_base<typename Map::const_iterator>& o)
	: const_iterator_base<typename Map::const_iterator>(o) { }
      // 空表的只读首尾仅依赖外壳地址。
      const_iterator(const compact_map_base* m) : const_iterator_base<typename Map::const_iterator>(m) { }
      // 绑定底层只读位置，保留所属表。
      const_iterator(const compact_map_base* m, const typename Map::const_iterator& i)
	: const_iterator_base<typename Map::const_iterator>(m, i) { }
  };
  // 反向游标从键序末端向前访问可写值。
  class reverse_iterator : public iterator_base<typename Map::reverse_iterator> {
    public:
      // 默认反向位置不代表具体节点。
      reverse_iterator() { }
      // 复用基类保存的反向位置。
      reverse_iterator(const iterator_base<typename Map::reverse_iterator>& o)
	: iterator_base<typename Map::reverse_iterator>(o) { }
      // 未分配时反向起止位置使用同一外壳。
      reverse_iterator(compact_map_base* m) : iterator_base<typename Map::reverse_iterator>(m) { }
      // 包装底层反向迭代器及所属表。
      reverse_iterator(compact_map_base* m, const typename Map::reverse_iterator& i)
	: iterator_base<typename Map::reverse_iterator>(m, i) { }
  };
  // 常量映射的逆序遍历也不需要分配空表。
  class const_reverse_iterator : public const_iterator_base<typename Map::const_reverse_iterator> {
    public:
      // 默认游标尚无可访问的反向位置。
      const_reverse_iterator() { }
      // 从对应基类位置初始化只读反向游标。
      const_reverse_iterator(const iterator_base<typename Map::const_reverse_iterator>& o)
	: iterator_base<typename Map::const_reverse_iterator>(o) { }
      // 仅绑定外壳来表示空的逆序范围。
      const_reverse_iterator(const compact_map_base* m) : const_iterator_base<typename Map::const_reverse_iterator>(m) { }
      // 保存底层常量反向位置供只读访问。
      const_reverse_iterator(const compact_map_base* m, const typename Map::const_reverse_iterator& i)
	: const_iterator_base<typename Map::const_reverse_iterator>(m, i) { }
  };
  // 复制时独立拥有底层表，源未分配则保持空指针。
  compact_map_base(const compact_map_base& o) {
    // 仅为已有底层对象的源表分配空间。
    if (o.map) {
      alloc_internal();
      // 复制所有键值对，后续修改互不影响容器节点。
      *map = *o.map;
    }
  }
  // 默认构造不分配映射。
  compact_map_base() {}
  // 独占指针随外壳析构释放剩余节点。
  ~compact_map_base() {}

  // 未分配和已分配但无条目都属于空表。
  bool empty() const {
    return !map || map->empty();
  }
  // 未分配时直接返回零，无需构造容器。
  size_t size() const {
    return map ? map->size() : 0;
  }
  // 比较逻辑内容，空表不因分配状态不同而不等。
  bool operator==(const compact_map_base& o) const {
    return (empty() && o.empty()) || (map && o.map && *map == *o.map);
  }
  // 不等判断沿用相同的空表规则。
  bool operator!=(const compact_map_base& o) const {
    return !(*this == o);
  }
  // 未分配时无匹配项，多重映射可能返回多个匹配。
  size_t count (const Key& k) const {
    return map ? map->count(k) : 0;
  }
  // 删除指定项并返回可继续遍历的位置，供提交等待队列边删边走。
  iterator erase (iterator p) {
    // 只有存在底层表才可使用底层游标。
    if (map) {
      // 禁止用另一张表的迭代器删除本表节点。
      ceph_assert(this == p.map);
      // 先取得底层删除操作返回的后继。
      auto it = map->erase(p.it);
      // 删除最后一项时连同底层表一起释放。
      if (map->empty()) {
        free_internal();
        // 原后继随底层表失效，改用只含外壳的尾位置。
        return iterator(this);
      } else {
        // 仍有节点时保留底层返回的后继位置。
        return iterator(this, it);
      }
    } else {
      // 未分配时直接返回空范围的末端。
      return iterator(this);
    }
  }
  // 按键删除所有匹配项，返回实际删除数量。
  size_t erase (const Key& k) {
    // 未分配时无需尝试查找。
    if (!map)
      return 0;
    // 在可能释放表之前保存删除数量。
    size_t r = map->erase(k);
    // 最后一组键被移除后恢复为未分配状态。
    if (map->empty())
	free_internal();
    return r;
  }
  // 整体释放容器，避免空表继续占用堆空间。
  void clear() {
    free_internal();
  }
  // 只交换独占指针，原游标绑定的外壳不会跟着交换。
  void swap(compact_map_base& o) {
    map.swap(o.map);
  }
  // 赋值时根据源表的分配状态复制或释放。
  compact_map_base& operator=(const compact_map_base& o) {
    // 源表存在时可以复用目标已有的底层对象。
    if (o.map) {
      alloc_internal();
      // 用源内容替换目标表的原有键值对。
      *map = *o.map;
    } else
      // 源未分配时目标也不保留旧表。
      free_internal();
    return *this;
  }
  // 此入口要求底层插入结果能直接作为迭代位置包装。
  iterator insert(const std::pair<const Key, T>& val) {
    // 插入第一项之前先建立表。
    alloc_internal();
    return iterator(this, map->insert(val));
  }
  // 原位构造并同时返回键的位置和是否新增。
  template <class... Args>
  std::pair<iterator,bool> emplace ( Args&&... args ) {
    alloc_internal();
    // 转发构造参数，由底层唯一键映射判定重复。
    auto em = map->emplace(std::forward<Args>(args)...);
    // 重复键也会返回已有条目的位置。
    return std::pair<iterator,bool>(iterator(this, em.first), em.second);
  }
  // 未分配时返回空范围，否则从键序首项开始。
  iterator begin() {
   if (!map)
     return iterator(this);
   return iterator(this, map->begin());
  }
  // 尾后位置与同一外壳的空起点相等。
  iterator end() {
   if (!map)
     return iterator(this);
   return iterator(this, map->end());
  }
  // 反向起点指向排序末项，未分配时与反向终点相同。
  reverse_iterator rbegin() {
   if (!map)
     return reverse_iterator(this);
   return reverse_iterator(this, map->rbegin());
  }
  // 反向终点表示已越过排序首项。
  reverse_iterator rend() {
   if (!map)
     return reverse_iterator(this);
   return reverse_iterator(this, map->rend());
  }
  // 精确查找不创建条目，未分配时直接返回尾位置。
  iterator find(const Key& k) {
    if (!map)
      return iterator(this);
    return iterator(this, map->find(k));
  }
  // 从第一个按比较器不小于目标键的位置开始，空表返回末端。
  iterator lower_bound(const Key& k) {
    if (!map)
      return iterator(this);
    return iterator(this, map->lower_bound(k));
  }
  // 跳过所有等价键，未分配时没有更大的键。
  iterator upper_bound(const Key& k) {
    if (!map)
      return iterator(this);
    return iterator(this, map->upper_bound(k));
  }
  // 只读遍历从首项开始，空表不触发分配。
  const_iterator begin() const {
   if (!map)
     return const_iterator(this);
   return const_iterator(this, map->begin());
  }
  // 用同一外壳构造只读尾后位置。
  const_iterator end() const {
   if (!map)
     return const_iterator(this);
   return const_iterator(this, map->end());
  }
  // 常量视图从最后一项逆序读取，空表直接到终点。
  const_reverse_iterator rbegin() const {
   if (!map)
     return const_reverse_iterator(this);
   return const_reverse_iterator(this, map->rbegin());
  }
  // 只读逆序的停止位置不可解引用。
  const_reverse_iterator rend() const {
   if (!map)
     return const_reverse_iterator(this);
   return const_reverse_iterator(this, map->rend());
  }
  // 只读查找未命中或未分配都得到尾位置。
  const_iterator find(const Key& k) const {
    if (!map)
      return const_iterator(this);
    return const_iterator(this, map->find(k));
  }
  // 返回只读下界，可定位首个等价键或插入点。
  const_iterator lower_bound(const Key& k) const {
    if (!map)
      return const_iterator(this);
    return const_iterator(this, map->lower_bound(k));
  }
  // 返回只读上界，等价键组一直延伸到该位置之前。
  const_iterator upper_bound(const Key& k) const {
    if (!map)
      return const_iterator(this);
    return const_iterator(this, map->upper_bound(k));
  }
  // 与底层映射共用编码格式，不写入指针状态。
  void encode(ceph::buffer::list &bl) const {
    using ceph::encode;
    // 已分配时由底层编码器写计数及条目。
    if (map)
      encode(*map, bl);
    else
      // 未分配时只写三十二位零条目数。
      encode((uint32_t)0, bl);
  }
  // 将协商得到的特性位传给底层映射编码器。
  void encode(ceph::buffer::list &bl, uint64_t features) const {
    using ceph::encode;
    // 有表时由键值编码决定如何使用特性。
    if (map)
      encode(*map, bl, features);
    else
      // 空表仍只占固定的计数字段。
      encode((uint32_t)0, bl);
  }
  // 先读取数量，再决定是否需要底层存储。
  void decode(ceph::buffer::list::const_iterator& p) {
    using ceph::decode;
    using ceph::decode_nohead;
    uint32_t n;
    // 计数已在这里消费，后续不能再次读取头部。
    decode(n, p);
    // 只有非零数量需要准备底层表。
    if (n > 0) {
      alloc_internal();
      // 按已读数量替换条目，后续异常没有恢复旧表的步骤。
      decode_nohead(n, *map, p);
    } else
      // 零条目也要丢弃目标原来持有的数据。
      free_internal();
  }
};

// 让通用编码调用沿用紧凑映射的空表表示。
template<class Key, class T, class Map>
inline void encode(const compact_map_base<Key, T, Map>& m, ceph::buffer::list& bl) {
  m.encode(bl);
}
// 带特性入口将位掩码原样传给成员编码函数。
template<class Key, class T, class Map>
inline void encode(const compact_map_base<Key, T, Map>& m, ceph::buffer::list& bl,
		   uint64_t features) {
  m.encode(bl, features);
}
// 通过引用推进输入位置，返回时由外层继续读下一字段。
template<class Key, class T, class Map>
inline void decode(compact_map_base<Key, T, Map>& m, ceph::buffer::list::const_iterator& p) {
  m.decode(p);
}

// 唯一键映射在首次下标访问时才分配底层表。
template <class Key, class T, class Compare = std::less<Key>, class Alloc = std::allocator< std::pair<const Key, T> > >
class compact_map : public compact_map_base<Key, T, std::map<Key,T,Compare,Alloc> > {
public:
  // 下标会创建缺失键，单纯查询应使用查找接口。
  T& operator[](const Key& k) {
    // 即使原来是空表也要为返回的引用准备存储。
    this->alloc_internal();
    // 缺键时值初始化，例如目录按版本建立首个等待队列。
    return (*(this->map))[k];
  }
};

template <class Key, class T, class Compare = std::less<Key>, class Alloc = std::allocator< std::pair<const Key, T> > >
inline std::ostream& operator<<(std::ostream& out, const compact_map<Key, T, Compare, Alloc>& m)
{
  out << "{";
  bool first = true;
  for (const auto &p : m) {
    if (!first)
      out << ",";
    out << p.first << "=" << p.second;
    first = false;
  }
  out << "}";
  return out;
}

// 多重映射允许等价键共存，按键删除会移除整组。
template <class Key, class T, class Compare = std::less<Key>, class Alloc = std::allocator< std::pair<const Key, T> > >
class compact_multimap : public compact_map_base<Key, T, std::multimap<Key,T,Compare,Alloc> > {
};

template <class Key, class T, class Compare = std::less<Key>, class Alloc = std::allocator< std::pair<const Key, T> > >
inline std::ostream& operator<<(std::ostream& out, const compact_multimap<Key, T, Compare, Alloc>& m)
{
  out << "{{";
  bool first = true;
  for (const auto &p : m) {
    if (!first)
      out << ",";
    out << p.first << "=" << p.second;
    first = false;
  }
  out << "}}";
  return out;
}
#endif
