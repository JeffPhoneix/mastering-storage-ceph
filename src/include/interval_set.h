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


#ifndef CEPH_INTERVAL_SET_H
#define CEPH_INTERVAL_SET_H

#include <iterator>
#include <map>
#include <ostream>
#include <fmt/ranges.h>
#include "common/fmt_common.h"
#include "common/dout.h"

#include "encoding.h"

/* strict_mode_assert is a standard ceph_assert() in product code. Some tests
 * (specifically test_interval_set.cc) can override this macro with an
 * exception.
 */
#ifndef strict_mode_assert
#define strict_mode_assert(expr) ceph_assert(expr)
#endif

/*
 * *** NOTE ***
 *
 * This class is written to work with a variety of map-like containers,
 * *include* ones that invalidate iterators when they are modified (e.g.,
 * flat_map and btree_map).
 */

// 用有序的起点和长度表示左闭右开区间，正常插入后相邻段合并，严格模式还要求新段不重叠。
template<typename T, template<typename, typename, typename ...> class C = std::map, bool strict = true>
class interval_set {
 public:
  enum UnittestType { test_strict = strict }; // Required by test_interval_set.cc
  // 键为起点，值为长度，底层容器必须支持按起点定位前驱和后继。
  using Map = C<T, T>;
  // 每个条目描述一整段连续范围。
  using value_type = typename Map::value_type;
  // 起点和长度使用同一类型，调用方需保证端点相加可表示。
  using offset_type = T;
  using length_type = T;
  // 引用直接指向映射条目，修改时须同步维护集合不变量。
  using reference = value_type&;
  using const_reference = const value_type&;
  // 段数沿用底层容器的计数类型。
  using size_type = typename Map::size_type;

  // 只读遍历可从当前可写位置转换而来。
  class const_iterator;

  // 迭代器每步跨过一个区间，区间内部的各个位置不会逐个枚举。
  class iterator
  {
    public:
        // 迭代距离按条目计，解引用得到底层起点与长度对。
        using difference_type = ssize_t;
        using value_type = typename Map::value_type;
        using pointer = typename Map::value_type*;
        using reference = typename Map::value_type&;
        // 对泛型算法声明前向遍历能力，类内另提供回退操作。
        using iterator_category = std::forward_iterator_tag;

        // 包装已有的映射位置，不复制整段数据。
        explicit iterator(typename Map::iterator iter)
          : _iter(iter)
        { }

        // For the copy constructor and assignment operator, the compiler-generated functions, which
        // perform simple bitwise copying, should be fine.

        // 两个位置是否相同由底层迭代器判断。
        bool operator==(const iterator& rhs) const {
          return (_iter == rhs._iter);
        }

        // 与尾后位置比较可判断是否还有区间。
        bool operator!=(const iterator& rhs) const {
          return (_iter != rhs._iter);
        }

        // Dereference this iterator to get a pair.
        // 返回原条目的引用，底层容器修改后该引用可能失效。
        reference operator*() const {
          return *_iter;
        }

        // Return the interval start.
        // 起点是本段覆盖的第一个位置。
        offset_type get_start() const {
          return _iter->first;
        }

        // Return the interval length.
        // 长度是本段覆盖量，不能当作结束偏移。
        length_type get_len() const {
          return _iter->second;
        }

        // 右端点本身不属于本段，可直接作为下一次查找的起点。
        offset_type get_end() const {
          return _iter->first + _iter->second;
        }

        // Set the interval length.
        // 这里只改映射中的长度，不调整总量缓存，也不与邻段合并。
        void set_len(const length_type& len) {
          _iter->second = len;
        }

        // Preincrement
        // 前置推进后返回指向下一段的当前迭代器。
        iterator& operator++()
        {
          ++_iter;
          return *this;
        }

        // Postincrement
        // 后置推进保留原位置的副本供调用者使用。
        iterator operator++(int)
        {
          iterator prev(_iter);
          ++_iter;
          return prev;
        }

        // Predecrement
        // 前置回退需要当前位置有前驱，可从非空集合尾后移到最后一段。
        iterator& operator--()
        {
          --_iter;
          return *this;
        }

        // Postdecrement
        // 后置回退返回移动前的位置。
        iterator operator--(int)
        {
          iterator prev(_iter);
          --_iter;
          return prev;
        }

    friend class interval_set::const_iterator;

    protected:
        // 保存底层位置，插入和删除后的有效性取决于容器实现。
        typename Map::iterator _iter;
    friend class interval_set;
  };

  // 只读遍历仍按起点排序，不能经解引用改写段长。
  class const_iterator
  {
    public:
        // 只读条目保留起点和长度，迭代距离仍以段为单位。
        using difference_type = ssize_t;
        using value_type = const typename Map::value_type;
        using pointer = const typename Map::value_type*;
        using reference = const typename Map::value_type&;
        using iterator_category = std::forward_iterator_tag;

        // 从底层只读位置构造，不延长集合的生命周期。
        explicit const_iterator(typename Map::const_iterator iter)
          : _iter(iter)
        { }

        // 转换只改变访问权限，保留当前段的位置。
        const_iterator(const iterator &i)
	  : _iter(i._iter)
        { }

        // For the copy constructor and assignment operator, the compiler-generated functions, which
        // perform simple bitwise copying, should be fine.

        // 比较当前位置，两个区间内容相同不代表迭代器相同。
        bool operator==(const const_iterator& rhs) const {
          return (_iter == rhs._iter);
        }

        // 只读循环通过与尾后哨兵比较决定是否继续。
        bool operator!=(const const_iterator& rhs) const {
          return (_iter != rhs._iter);
        }

        // Dereference this iterator to get a pair.
        // 引用原有条目，避免在遍历时复制键和值。
        reference operator*() const {
          return *_iter;
        }

        // Return the interval start.
        // 返回包含在区间内的左边界。
        offset_type get_start() const {
          return _iter->first;
        }
        // 起点加长度给出不包含在区间内的右边界。
        offset_type get_end() const {
          return _iter->first + _iter->second;
        }

        // Return the interval length.
        // 直接取存储的段长，无需用下一段起点推算。
        length_type get_len() const {
          return _iter->second;
        }

        // Preincrement
        // 前置递增直接移到下一条只读记录。
        const_iterator& operator++()
        {
          ++_iter;
          return *this;
        }

        // Postincrement
        // 后置递增先保存当前位置再推进。
        const_iterator operator++(int)
        {
          const_iterator prev(_iter);
          ++_iter;
          return prev;
        }

        // Predecrement
        // 此处声明返回可写迭代器引用，使用时需留意与只读自身的类型差异。
        iterator& operator--()
        {
          --_iter;
          return *this;
        }

        // Postdecrement
        // 此后置重载也使用可写迭代器保存旧位置，依赖底层迭代器的转换能力。
        iterator operator--(int)
        {
          iterator prev(_iter);
          --_iter;
          return prev;
        }

    protected:
        // 只持有映射的只读迭代器，集合销毁后不可再访问。
        typename Map::const_iterator _iter;
  };

  // 空集合从零覆盖量开始。
  interval_set() = default;
  // 接管已按区间规则组织的映射，这里不会合并相邻或重叠记录。
  interval_set(Map&& other) {
    m.swap(other);
    // 逐段累加长度建立缓存，空洞不计入覆盖量。
    for (const auto& p : m) {
      _size += p.second;
    }
  }

  // 返回映射条目数，单个长区间也只计一段。
  size_type num_intervals() const
  {
    return m.size();
  }

  // 从最小起点开始可写遍历，空集合直接得到尾后位置。
  iterator begin() {
    return iterator(m.begin());
  }

  // 优先返回覆盖查询点的段，落在空洞时才返回后继段。
  iterator lower_bound(T start) {
    return iterator(find_inc_m(start));
  }

  // 尾后位置只用于判断遍历结束，不可解引用。
  iterator end() {
    return iterator(m.end());
  }

  // 只读遍历从最靠左的区间开始。
  const_iterator begin() const {
    return const_iterator(m.begin());
  }

  // 即使前段起点小于查询值，只要仍覆盖查询点就返回前段。
  const_iterator lower_bound(T start) const {
    return const_iterator(find_inc(start));
  }

  // 只读查找无结果时返回此哨兵。
  const_iterator end() const {
    return const_iterator(m.end());
  }

  void print(std::ostream& os) const {
    os << "[";
    bool first = true;
    for (const auto& [start, len] : *this) {
      if (!first) {
        os << ",";
      }
      os << start << "~" << len;
      first = false;
    }
    os << "]";
  }

  std::string fmt_print() const
  requires fmt::formattable<T> {
    std::string s = "[";
    bool first = true;
    for (const auto& [start, len] : *this) {
      if (!first) {
        s += ",";
      } else {
        first = false;
      }
      s += fmt::format("{}~{}", start, len);
    }
    s += "]";
    return s;
  }

  // helpers
 private:
  // 查找覆盖指定位置或位于其后的第一段。
  auto find_inc(T start) const {
    // 先找起点不小于查询值的条目，恰好命中时无需回看。
    auto p = m.lower_bound(start);  // p->first >= start
    // 只有存在前驱且未命中起点时，才可能落在前一段内部。
    if (p != m.begin() &&
        (p == m.end() || p->first > start)) {
      --p;   // might overlap?
      // 前段恰好在查询点结束也不包含它，应恢复到原候选位置。
      if (p->first + p->second <= start)
        ++p; // it doesn't.
    }
    return p;
  }
  
  // 删除和裁剪需要可写位置，查找仍采用左闭右开规则。
  auto find_inc_m(T start) {
    auto p = m.lower_bound(start);
    // 当前键偏大或已到末尾时，检查唯一可能包含查询点的前驱。
    if (p != m.begin() &&
        (p == m.end() || p->first > start)) {
      --p;   // might overlap?
      // 前驱没有覆盖查询点时返回后继，后继也可能是尾后位置。
      if (p->first + p->second <= start)
        ++p; // it doesn't.
    }
    return p;
  }
  
  // 插入查找还要保留从左侧紧贴新段的前驱。
  auto find_adj(T start) const {
    auto p = m.lower_bound(start);
    // 没有精确命中且存在前驱时才回看左邻。
    if (p != m.begin() &&
        (p == m.end() || p->first > start)) {
      --p;   // might touch?
      // 仅当中间存在空洞才放弃前驱，端点相等时可以合并。
      if (p->first + p->second < start)
        ++p; // it doesn't.
    }
    return p;
  }
  
  // 为合并取得可写候选，优先选择覆盖或紧贴起点的左段。
  auto find_adj_m(T start) {
    auto p = m.lower_bound(start);
    // 右侧候选未精确命中时检查左段是否可扩展。
    if (p != m.begin() &&
        (p == m.end() || p->first > start)) {
      --p;   // might touch?
      // 严格小于才表示有间隔，等于时保留前驱供追加。
      if (p->first + p->second < start)
        ++p; // it doesn't.
    }
    return p;
  }

  // 覆盖量悬殊时以较小集合为基准，按偏移在大集合中跳查交集。
  void intersection_size_asym(const interval_set &s, const interval_set &l) {
    auto ps = s.m.begin();
    // 调用方已排除空集，首段起点可作为首次查找位置。
    ceph_assert(ps != s.m.end());
    auto offset = ps->first;
    bool first = true;
    // 交集按起点递增产生，用上次插入返回的位置提示下次插入。
    auto mi = m.begin();

    // 每轮至少跳过已处理的范围，任一侧耗尽即结束。
    while (1) {
      if (first)
        first = false;
      // 查找覆盖当前偏移或紧随它的大集合区间。
      auto pl = l.find_inc(offset);
      // 大集合右侧已无候选，后续小集合区间也不会相交。
      if (pl == l.m.end())
        break;
      // 跳过在大段开始前已结束的小段，端点相接不计入交集。
      while (ps != s.m.end() && ps->first + ps->second <= pl->first)
        ++ps;
      // 小集合已遍历完，无需再查大集合。
      if (ps == s.m.end())
        break;
      // 默认从大段右端继续查找，避免重复计入同一段。
      offset = pl->first + pl->second;
      // 大段在小段起点前结束时，直接跳到尚未处理的小段起点。
      if (offset <= ps->first) {
        offset = ps->first;
        continue;
      }

      // 起点和长度都相同时整段属于交集，可连续复制相等条目。
      if (*ps == *pl) {
        do {
          // 提示插入后使用返回的新位置，兼容插入会使迭代器失效的映射。
          mi = m.insert(mi, *ps);
          // 每复制一段只加一次长度，两边游标同时推进。
          _size += ps->second;
          ++ps;
          ++pl;
        } while (ps != s.m.end() && pl != l.m.end() && *ps == *pl);
        // 已复制最后一个小段时不能再取下一段起点。
        if (ps == s.m.end())
          break;
        // 从首个不匹配的小段重新在大集合定位。
        offset = ps->first;
        continue;
      }

      // 交集左端取较晚起点，右端取较早终点。
      auto start = std::max<T>(ps->first, pl->first);
      auto en = std::min<T>(ps->first + ps->second, offset);
      // 前面已经排除相离和仅相接的情形，结果长度必须为正。
      strict_mode_assert(en > start);
      // 只存交叠部分并把实际长度加到结果总量。
      mi = m.emplace_hint(mi, start, en - start);
      _size += mi->second;
      // 小段已在大段内结束时换下一小段，否则保留它去匹配后续大段。
      if (ps->first + ps->second <= offset) {
        ++ps;
        // 小段耗尽后立即结束，避免读取尾后位置。
        if (ps == s.m.end())
          break;
        offset = ps->first;
      }
    }
  }

  // 覆盖量接近时顺序扫描，要求本集合每段都被对方某一整段包含。
  bool subset_size_sym(const interval_set &b) const {
    auto pa = m.begin(), pb = b.m.begin();
    const auto a_end = m.end(), b_end = b.m.end();

    // 两端都有候选时逐段检查覆盖关系。
    while (pa != a_end && pb != b_end) {
      // 先跳过在待查段之前结束的所有候选。
      while (pb->first + pb->second <= pa->first) {
        ++pb;
        // 对方已无后继而本方还有待查段，必然不是子集。
        if (pb == b_end)
          return false;
      }

      // 连续相同的条目可成对跳过，无需逐一比较端点。
      if (*pa == *pb) {
        do {
          ++pa;
          ++pb;
        } while (pa != a_end && pb != b_end && *pa == *pb);
        continue;
      }

      // interval begins before other
      // 本段起点落在候选左侧的空洞中，后续段无法补齐。
      if (pa->first < pb->first)
        return false;
      // interval is longer than other
      // 本段伸出候选右边界时中间必有空洞，不能靠下一段补足。
      if (pa->first + pa->second > pb->first + pb->second)
        return false;

      // 当前候选可能覆盖多个小段，只推进待检查的一侧。
      ++pa;
    }

    // 只有本方所有条目均通过检查才成立。
    return pa == a_end;
  }
  
 public:
  // 先比较覆盖总量快速排除差异，再比较每一段的位置和长度。
  bool operator==(const interval_set& other) const {
    return _size == other._size && m == other.m;
  }

  // 返回各段长度之和，例如快照重叠区间用它统计共享字节数。
  uint64_t size() const {
    return _size;
  }

  // 编码空间由底层映射决定，缓存的总覆盖量无需单独存储。
  void bound_encode(size_t& p) const {
    denc_traits<Map>::bound_encode(m, p);
  }
  // 连续写入起点到长度的映射，保持与底层容器相同的格式。
  void encode(ceph::buffer::list::contiguous_appender& p) const {
    denc(m, p);
  }
  // 从连续输入恢复映射，成功后再重建总覆盖量。
  void decode(ceph::buffer::ptr::const_iterator& p) {
    denc(m, p);
    // 清除旧缓存，逐条累加解码后的长度，不重新归并区间。
    _size = 0;
    for (const auto& p : m) {
      _size += p.second;
    }
  }
  // 从分段链读取时同样只传输映射内容。
  void decode(ceph::buffer::list::iterator& p) {
    denc(m, p);
    // 映射读取成功后按新条目重算总量，避免把旧集合大小算入。
    _size = 0;
    for (const auto& p : m) {
      _size += p.second;
    }
  }

  // 外层已知段数时省略映射计数，只写各段起点和长度。
  void encode_nohead(ceph::buffer::list::contiguous_appender& p) const {
    denc_traits<Map>::encode_nohead(m, p);
  }
  // 外部提供的数量是区间个数，不能传覆盖长度。
  void decode_nohead(int n, ceph::buffer::ptr::const_iterator& p) {
    denc_traits<Map>::decode_nohead(n, m, p);
    // 无头格式也没有总量字段，需要遍历各段重新累计。
    _size = 0;
    for (const auto& p : m) {
      _size += p.second;
    }
  }

  // 清空条目时同步归零缓存，后续插入从空集合开始计数。
  void clear() {
    m.clear();
    _size = 0;
  }

  // 单点命中后才会填写调用方提供的起点和长度地址。
  bool contains(T i, T *pstart=0, T *plen=0) const {
    auto p = find_inc(i);
    // 没有候选或下一段尚未开始，都说明查询点未被覆盖。
    if (p == m.end()) return false;
    if (p->first > i) return false;
    // 右端点被排除，只有严格位于终点之前的位置才算命中。
    if (p->first+p->second <= i) return false;
    ceph_assert(p->first <= i && p->first+p->second > i);
    // 可按需取回整个命中段的起点和长度。
    if (pstart)
      *pstart = p->first;
    if (plen)
      *plen = p->second;
    return true;
  }
  // 范围检查要求起点先命中某段，即使请求长度为零也执行此检查。
  bool contains(T start, T len) const {
    auto p = find_inc(start);
    // 找不到候选或候选不覆盖起点时，无需继续比较右端。
    if (p == m.end()) return false;
    if (p->first > start) return false;
    if (p->first+p->second <= start) return false;
    ceph_assert(p->first <= start && p->first+p->second > start);
    // 请求末端可以与段末端相等，超出则无法被单段覆盖。
    if (p->first+p->second < start+len) return false;
    return true;
  }
  // 与待查集合求交，只有未损失任何区间时才算完整包含。
  bool contains(interval_set const &other) const {
    interval_set tmp;
    tmp.intersection_of(*this, other);
    return tmp == other;
  }
  // 将查询范围作为单段集合求交，严格模式下插入长度必须为正。
  bool intersects(T start, T len) const {
    interval_set a;
    a.insert(start, len);
    interval_set i;
    i.intersection_of( *this, a );
    // 仅在端点相接时没有共同位置，交集仍为空。
    if (i.empty()) return false;
    return true;
  }

  // outer range of set
  // 以有无映射条目判断空集，无需扫描总长度。
  bool empty() const {
    return m.empty();
  }
  // 取最小起点前必须确认至少存在一段。
  offset_type range_start() const {
    ceph_assert(!empty());
    auto p = m.begin();
    return p->first;
  }
  // 最后一段的排他终点给出外边界，中间可能含有空洞。
  offset_type range_end() const {
    ceph_assert(!empty());
    auto p = m.rbegin();
    return p->first + p->second;
  }

  // interval start after p (where p not in set)
  // 查询点须位于集合之外，此时有候选就意味着右侧还有段。
  bool starts_after(T i) const {
    ceph_assert(!contains(i));
    auto p = find_inc(i);
    // 尾后哨兵表示查询点已经越过所有区间。
    if (p == m.end()) return false;
    return true;
  }
  // 调用前须确认查询点未命中且右侧有段，此处直接解引用候选。
  offset_type start_after(T i) const {
    ceph_assert(!contains(i));
    auto p = find_inc(i);
    return p->first;
  }

  // interval end that contains start
  // 查询点必须已被覆盖，返回所在段的排他终点。
  offset_type end_after(T start) const {
    ceph_assert(contains(start));
    auto p = find_inc(start);
    return p->first+p->second;
  }
  
  // 单点按长度为一的区间插入，仍服从当前严格模式。
  void insert(T val) {
    insert(val, 1);
  }

  // 严格插入只接受全新的覆盖范围，可选输出返回合并后的完整区间。
  /** This insert function adds an interval into the interval map, for cases
   * where intervals are required to never overlap. Inserts must be a new
   * interval or append to an existing interval. Adding an interval which
   * intersects with an existing interval will result in an assert firing.
   *
   * NOTE: Unless you need the policing provided by this function, you are
   *       probably better off with union_insert().
   *
   * @param start - the offset at the start of the interval
   * @param len - the length of the interval being added.
   * @param pstart (optional) returns the start of the resulting interval
   * @param plen (optional) returns the length of the resulting interval.
   */
  void insert(T start, T len, T *pstart=0, T *plen=0) requires (strict)
  {
    //cout << "insert " << start << "~" << len << endl;
    // 长度必须为正，调用方还须保证与原有覆盖范围不重复。
    ceph_assert(len > 0);
    // 按不重叠的前提先累计全部新长度，后续断言失败没有回滚路径。
    _size += len;
    // 查找左侧可接续的段或右侧首个候选。
    auto p = find_adj_m(start);
    // 没有邻段可合并时直接新增，输出与输入范围相同。
    if (p == m.end()) {
      m[start] = len;                  // new interval
      if (pstart)
	*pstart = start;
      if (plen)
	*plen = len;
    } else {
      // 候选从左侧延伸而来，只允许其终点恰好等于新起点。
      if (p->first < start) {

        // 终点越过起点意味着重复覆盖，严格模式将其视为调用错误。
        if (p->first + p->second != start) {
          //cout << "p is " << p->first << "~" << p->second << ", start is " << start << ", len is " << len << endl;
          strict_mode_assert(false);
        }

        // 向右延长原段，原有起点也就是合并后起点。
        p->second += len;               // append to end

        // 检查新段是否刚好填满左右两段间的空洞。
        auto n = p;
        ++n;
	if (pstart)
	  *pstart = p->first;
        // 新右端贴住下一段时，把该段长度也并入左段。
        if (n != m.end() &&
            start+len == n->first) {   // combine with next, too!
          p->second += n->second;
	  // 在删除后继使迭代器可能失效前传回最终长度。
	  if (plen)
	    *plen = p->second;
          // 后继已包含在合并段中，只删条目，不再调整总量。
          m.erase(n);
        } else {
          // 没有接到下一段时必须留有空洞，越过下一段起点也属于重叠。
          strict_mode_assert(n == m.end() || start + len < n->first);
	  if (plen)
	    *plen = p->second;
	}
      } else {
        // 新段恰好贴在右段之前，合并后起点改为新段起点。
        if (start+len == p->first) {
	  if (pstart)
	    *pstart = start;
	  // 输出长度包含原右段，新增覆盖量仍只有传入长度。
	  if (plen)
	    *plen = len + p->second;
	  // 改键需要先保存旧长度，删除后原迭代器不可再用。
	  T psecond = p->second;
          m.erase(p);
          m[start] = len + psecond;  // append to front
        } else {
          // 无法前接时右段必须严格位于新终点之后，才能单独建段。
          strict_mode_assert(p->first > start+len);
	  if (pstart)
	    *pstart = start;
	  if (plen)
	    *plen = len;
          m[start] = len;              // new interval
        }
      }
    }
  }

  // 允许重叠的插入会合并所有相接区间，只把原来未覆盖的长度计入总量。
  /** This insert method adds an interval into the interval map, without any
   * restrictions. The interval can prepend/append/span any number of existing
   * intervals.
   *
   * @param start - the offset at the start of the interval
   * @param len - the length of the interval being added.
   */
  void union_insert(T start, T len) {
    //cout << "insert " << start << "~" << len << endl;
    // 先假定整段都是新增范围，再逐段扣除重复部分。
    T new_len = len;
    // 查找时保留与左端相接的区间，避免产生相邻的独立条目。
    auto p = find_adj_m(start);
    T end = start + len;

    // 空范围没有新增覆盖量，也不创建零长条目。
    if(len == 0) {
      //No-op
    // 左右均无可合并候选，直接以新起点建段。
    } else if (p == m.end()) {
      m[start] = len;                  // new interval
    } else {
      // 左段覆盖或贴住新起点时沿用它的键。
      if (p->first < start) {
        T pend = p->first + p->second;
        // 重叠量止于两个终点中较早者，新段完全被包含时净增为零。
        new_len = new_len - (std::min(pend, end) - start); // Remove the overlap
        // 保留较远终点，避免插入子区间时缩短原段。
        p->second = std::max(pend, end) - p->first; // Adjust existing

        // Some usages of interval_set do not implement the + operator.
        auto n = p;
        ++n;
        // 逐个吸收起点未越过新右端的后继，删除返回的位置用于继续遍历。
        for (; n != m.end() && end >= n->first; n = m.erase(n)) {
          // The follow is split out to avoid template issues.
          // This adds the part of n which is not overlapping with the insert.
          // 用后继长度与新段深入后继的距离取小值，算出重复覆盖量。
          T a = n->second;
          T b = end - n->first;
          // 总量只扣掉重复部分，合并段还须接上后继超出新终点的尾部。
          new_len = new_len - std::min(a, b);
          p->second += n->second - std::min(a, b);
        }
      } else {
        // 没有可用左段时，以新起点为键重新组织所有被吸收的段。
        T old_len = 0;
        T new_end = end;
        // 顺序删除与新段重叠或相接的条目，同时累计它们原有的覆盖量。
        for (;p != m.end() && end >= p->first; p = m.erase(p)) {
          T pend = p->first + p->second;
          // 原段按位置有序且互不重叠，最后吸收的段决定是否延长右端。
          new_end = std::max(pend, end);
          old_len = old_len + p->second;
        }
        // 写回合并后的整个区间，扣除已计入总量的旧段长度。
        m[start] = new_end - start;
        new_len = new_end - start - old_len;
      }
    }

    // 统一按净增量更新缓存，重复插入同一范围不会重复计数。
    _size += new_len;
  }

  // 非严格模式把普通范围插入也解释为并集。
  void insert(T start, T len) requires(!strict)
  {
    union_insert(start, len);
  }

  // 映射和长度缓存必须一起交换，避免范围与统计不一致。
  void swap(interval_set& other) {
    m.swap(other.m);
    std::swap(_size, other._size);
  }
  
  // 整段删除前先扣掉长度，返回底层删除操作给出的有效后继。
  iterator erase(const iterator &i) {
    _size -= i.get_len();
    return iterator(m.erase(i._iter));
  }

  // 单点删除沿用长度为一的范围删除规则。
  void erase(T val) {
    erase(val, 1);
  }

  // 严格删除要求整段已被覆盖，回调可另行接收左右残段且不得修改当前集合。
  /* This variant of erase allows the client to determine whether touching
   * intervals should also be erased. This variant will assert that the
   * intersection of the interval (start~len) is entirely contained by a single
   * interval in *this.
   *
   * claim() must not modify *this: it may be called while the original
   * interval is still in the map.
   */
  void erase(T start, T len,
    std::function<bool(T, T)> claim = {}) requires (strict) {
    // 先定位包含起点的段，后面还要验证终点未越界。
    auto p = find_inc_m(start);

    // 假定请求合法先扣除指定长度，后续断言用于发现前提被破坏。
    _size -= len;

    // 找不到候选或候选起点过晚，都表示删除从空洞开始。
    strict_mode_assert(p != m.end());
    strict_mode_assert(p->first <= start);

    // 算出左侧保留长度，并核实同一段能覆盖整个删除范围。
    T before = start - p->first;
    strict_mode_assert(p->second >= before+len);
    // 在改写原段前记下右侧剩余长度，删除后无需再解引用旧位置。
    T after = p->second - before - len;
    // 有左残段时可沿用原键，也可由回调接收。
    if (before) {
      // 回调返回真表示左残段也从集合移除，需另扣其长度。
      if (claim && claim(p->first, before)) {
	_size -= before;
	m.erase(p);
      } else {
	// 未接收左段时仅缩短原记录，保留原来的起点。
	p->second = before;        // shorten bit before
      }
    } else {
      // 从段首开始删除时没有左侧内容，移除原键。
      m.erase(p);
    }
    // 右残段独立决定归属，回调看到的起点是删除范围的终点。
    if (after) {
      // 接收右段则额外扣除长度，否则在新起点恢复该段。
      if (claim && claim(start + len, after)) {
	_size -= after;
      } else {
	m[start + len] = after;
      }
    }
  }

  // 非严格删除可以跨越空洞和多段，只扣实际覆盖的部分。
  /** This variant of erase allows for general erases (making it useful for
   * functions like subtract). It can cope with any overlaps and will erase
   * multiple. entries.
   */
  void erase(T start, T len) requires(!strict) {
    T begin = start;
    T end = start + len;

    // 从覆盖起点的段或其后继开始，跳过左边无关的条目。
    auto p = find_inc_m(begin);

    // 达到删除终点或下一段已在范围之外时停止，端点相接不删除。
    while ( p != m.end() && begin < end && end > p->first) {
      T pend = p->first + p->second;

      // Skip any gap.
      // 遇到空洞把起点移到当前段首，避免空洞也被扣减。
      if (begin < p->first) begin = p->first;
      // 暂时扣除从当前删除起点到原段末尾的全部长度。
      _size -= pend - begin;

      // Truncate (delete later if empty)
      // 先只留下删除起点之前的前缀，空前缀稍后移除。
      p->second = begin - p->first;

      // Handle splits
      // 若删除在段内结束，需将右侧未删的尾部加回总量并另建一段。
      if (end < pend) {
        _size += pend - end;
        // For some maps, inserting here corrupts p, so we need
        // to insert, then recover p, so that we can delete it if needed.
        // 插入可能使旧位置失效，从返回的新段回退一步重新找到左段。
        p = m.insert(p, std::pair(end, pend-end));
        --p;
      }

      // Erase empty interval or move on.
      // 空前缀直接删除并取得有效后继，有剩余才正常递增。
      if (!p->second) p = m.erase(p);
      else ++p;

      // 用原段终点推进删除起点，跨越删除终点时下一轮自然停止。
      begin = pend;
    }
  }

  // 从指定位置起删除所有覆盖范围，无需构造可能溢出的最大终点。
  /** This general erase method erases after a particular offset.
  */
  void erase_after(T start) requires(!strict)
  {
    T begin = start;

    // 定位第一段受影响的区间，之前的段和总量保持不变。
    auto p = find_inc_m(begin);

    // 持续处理到映射末尾，只有首个命中段可能留下前缀。
    while ( p != m.end()) {
      T pend = p->first + p->second;

      // Skip any gap.
      // 把空洞跳到下一段首，只扣该段中实际存在的后缀。
      if (begin < p->first) begin = p->first;
      _size -= pend - begin;

      // Truncate (delete later if empty)
      // 保留截断点之前的长度，后续完整删除的段会被缩为零。
      p->second = begin - p->first;

      // Erase empty interval or move on.
      // 删除空段时沿用返回位置，避免递增失效迭代器。
      if (!p->second) p = m.erase(p);
      else ++p;

      // 以当前段原终点为下一轮起点，空洞将在下一轮跳过。
      begin = pend;
    }
  }

  // 非严格差集允许减数覆盖本集合以外的位置。
  void subtract(const interval_set &a) requires (!strict) {
    // 任一集合为空时结果不变，也无需访问非空范围边界。
    if (empty() || a.empty()) return;

    // 删除前保存原始外边界，供整个遍历复用。
    auto start = range_start();
    auto end = range_end();

    /* Only loop over the overlapping range of a */
    // 从可能覆盖左边界的减数段开始，越过原右边界后停止。
    for (auto ap = a.find_inc(start);
         ap != a.m.end() && ap->first <= end;
        ++ap) {
      // 每次只扣与当前集合实际相交的部分。
      erase(ap->first, ap->second);
    }
  }

  // 严格差集要求减数是子集，快照更新先取交集再调用此路径。
  void subtract(const interval_set &a) requires (strict) {
    // 逐段调用严格删除，任一段跨越空洞都会违反前提。
    for (const auto& [start, len] : a.m) {
      erase(start, len);
    }
  }

  // 批量插入沿用当前模式，严格模式下两集合不能重叠。
  void insert(const interval_set &a) {
    for (const auto& [start, len] : a.m) {
      insert(start, len);
    }
  }


  // 用两个独立输入重建交集，结果集合不能与任一输入共用对象。
  void intersection_of(const interval_set &a, const interval_set &b) {
    ceph_assert(&a != this);
    ceph_assert(&b != this);
    // 清除旧条目和覆盖量，空交集也能直接返回。
    clear();

    const interval_set *s, *l;

    // 按总覆盖长度区分大小，区间条目数并不参与选择。
    if (a.size() < b.size()) {
      s = &a;
      l = &b;
    } else {
      s = &b;
      l = &a;
    }

    // 空集与任何集合的交集都为空，同时避免后续除以零。
    if (!s->size())
      return;

    /*
     * Use the lower_bound algorithm for larger size ratios
     * where it performs better, but not for smaller size
     * ratios where sequential search performs better.
     */
    // 覆盖量相差至少十倍时在大集合跳查，完成后不再顺序扫描。
    if (l->size() / s->size() >= 10) {
      intersection_size_asym(*s, *l);
      return;
    }

    // 其余情况从两侧首段开始同步扫描，结果按起点递增插入。
    auto pa = a.m.begin();
    auto pb = b.m.begin();
    auto mi = m.begin();

    // 任一输入耗尽后都不再有新的交集。
    while (pa != a.m.end() && pb != b.m.end()) {
      // passing?
      // 左段在右段开始前已经结束时只推进左侧，端点相接也跳过。
      if (pa->first + pa->second <= pb->first) 
        { pa++;  continue; }
      // 右段完全在左段之前时对称地推进右侧。
      if (pb->first + pb->second <= pa->first) 
        { pb++;  continue; }

      // 起点和长度相同的连续区间可整段复制，两侧同时前进。
      if (*pa == *pb) {
        do {
          // 使用插入返回的位置作为新提示，同时累计本段覆盖量。
          mi = m.insert(mi, *pa);
          _size += pa->second;
          ++pa;
          ++pb;
        } while (pa != a.m.end() && pb != b.m.end() && *pa == *pb);
        continue;
      }

      // 不相等但有交集时，以较晚起点和较早终点截出公共范围。
      T start = std::max(pa->first, pb->first);
      T en = std::min(pa->first+pa->second, pb->first+pb->second);
      // 两个相离分支已被排除，交集一定有正长度。
      ceph_assert(en > start);
      // 保存交集的起点和长度，总量也只增加公共部分。
      mi = m.emplace_hint(mi, start, en - start);
      _size += mi->second;
      // 优先推进先结束的一侧，较长段仍可能与对方后续段相交。
      if (pa->first+pa->second > pb->first+pb->second)
        pb++;
      else
        pa++; 
    }
  }
  // 就地求交先把旧内容交换到临时集合，另一输入仍须独立。
  void intersection_of(const interval_set& b) {
    interval_set a;
    swap(a);
    // 旧范围由临时对象持有，计算结束后随其析构释放。
    intersection_of(a, b);
  }
  // 结果会先被清空，两个并集输入都不能引用结果自身。
  /** Clear the current interval set, then populate with a union of a and b.
   */
  void union_of(const interval_set &a, const interval_set &b) {
    ceph_assert(&a != this);
    ceph_assert(&b != this);
    clear();
    // 先合入第一组，再把第二组未覆盖的部分计入结果。
    union_of(a);
    union_of(b);
  }

  // 即使在严格模式也按并集规则合并各段，允许两边重叠。
  /** Union the current contents of the interval set with a */
  void union_of(const interval_set &a) {
    for (const auto& [start, len] : a.m) {
      union_insert(start, len);
    }
  }

  // 先按总量和最右边界排除不可能的子集，再核实每段覆盖关系。
  bool subset_of(const interval_set &big) const {
    // 空集始终是子集，无需读取边界。
    if (!size())
      return true;
    // 覆盖量更大时必有未被包含的位置，同时排除了对方为空的情形。
    if (size() > big.size())
      return false;
    // 自身最右终点越界时，即使总量更小也无法被包含。
    if (range_end() > big.range_end())
      return false;

    /*
     * Use the lower_bound algorithm for larger size ratios
     * where it performs better, but not for smaller size
     * ratios where sequential search performs better.
     */
    // 覆盖量比小于十时同步扫描，避免为每段重复查找。
    if (big.size() / size() < 10)
      return subset_size_sym(big);

    // 相差较大时逐段在大集合中定位，任一段不完整即失败。
    for (const auto& [start, len] : m) {
      if (!big.contains(start, len)) return false;
    }
    return true;
  }  

  // 从指定位置开始按实际覆盖量截取，空洞不消耗预算，结果与输入须分开。
  /*
   * build a subset of @other, starting at or after @start, and including
   * @len worth of values, skipping holes.  e.g.,
   *  span_of([5~10,20~5], 8, 5) -> [8~2,20~3]
   */
  void span_of(const interval_set &other, T start, T len) {
    clear();
    // 查找包含起点或在其后的第一段，查不到就保留空结果。
    auto p = other.find_inc(start);
    if (p == other.m.end())
      return;
    // 从段内开始时只考虑该段剩余的后缀。
    if (p->first < start) {
      // 防御性排除已在起点之前结束的候选。
      if (p->first + p->second < start)
	return;
      // 当前段不足时先取完整后缀，再从余量中扣掉已取部分。
      if (p->first + p->second < start + len) {
	T howmuch = p->second - (start - p->first);
	insert(start, howmuch);
	len -= howmuch;
	p++;
      } else {
	// 后缀足够时只取请求长度，严格插入要求此处长度为正。
	insert(start, len);
	return;
      }
    }
    // 跳过段间空洞继续取值，输入耗尽时可以少于请求量。
    while (p != other.m.end() && len > 0) {
      // 整段仍不够时全部纳入并推进到下一段。
      if (p->second < len) {
	insert(p->first, p->second);
	len -= p->second;
	p++;
      } else {
	// 最后一段只截取剩余预算所需的前缀。
	insert(p->first, len);
	return;
      }
    }
  }

  // 仅从右值移出底层映射，原对象的总量缓存没有随之清零。
  /*
   * Move contents of m into another Map. Use that instead of
   * encoding interval_set into bufferlist then decoding it back into Map.
   */
  Map detach() && {
    return std::move(m);
  }

  // 向外扩展到指定的正粒度，端点和取整中间值须可表示。
  /*
  * Round down interval starts and round up interval ends to specified alignment.
  */
  void align(T alignment) {
    interval_set tmp;
    // 遍历原映射并在临时集合重建，避免修改正在遍历的条目。
    for (const auto& [start, len] : m) {
      // 左端向下取整，右端向上取整后减去新左端得到长度。
      T aligned_start = (start / alignment) * alignment;
      T aligned_len = ((start + len + alignment - 1) / alignment) * alignment - aligned_start;

      // 对齐可能填平原空洞，用并集合并重叠部分以免重复计数。
      tmp.union_insert(aligned_start, aligned_len);
    }
    // 全部区间处理后一次交换映射和缓存，旧内容随临时对象释放。
    swap(tmp);
  }

private:
  // data
  // 缓存所有段长之和，既不含空洞也不表示区间个数。
  uint64_t _size = 0;
  // 按起点排序保存长度，查找依赖区间互不重叠且相邻段已经合并。
  Map m;   // map start -> len
};

// declare traits explicitly because (1) it's templatized, and (2) we
// want to include _nohead variants.
// 此编码特化匹配省略严格参数的默认严格集合，提供带头和无头两种入口。
template<typename T, template<typename, typename, typename ...> class C>
struct denc_traits<interval_set<T, C>> {
private:
  // 固定元素类型和底层映射模板，供各入口复用。
  using container_t = interval_set<T, C>;
public:
  // 允许通用直接编码分派使用此特化。
  static constexpr bool supported = true;
  // 区间个数随数据变化，编码长度没有固定上界。
  static constexpr bool bounded = false;
  // 区间映射编码无需额外协商特性位。
  static constexpr bool featured = false;
  // 由这里引用的编码特征决定是否可直接从分段输入读取。
  static constexpr bool need_contiguous = denc_traits<T, C<T,T>>::need_contiguous;
  // 按当前映射条目估算空间，不能用总覆盖量代替编码大小。
  static void bound_encode(const container_t& v, size_t& p) {
    v.bound_encode(p);
  }
  // 将预留的连续输出位置交给集合写入映射。
  static void encode(const container_t& v,
		     ceph::buffer::list::contiguous_appender& p) {
    v.encode(p);
  }
  // 单段读取完成后由集合自身恢复长度缓存。
  static void decode(container_t& v, ceph::buffer::ptr::const_iterator& p) {
    v.decode(p);
  }
  // 只有不要求连续内存时才提供分段链迭代器重载。
  template<typename U=T>
    static typename std::enable_if<sizeof(U) && !need_contiguous>::type
  decode(container_t& v, ceph::buffer::list::iterator& p) {
    v.decode(p);
  }
  // 已在外层写入段数时仅输出映射条目。
  static void encode_nohead(const container_t& v,
			    ceph::buffer::list::contiguous_appender& p) {
    v.encode_nohead(p);
  }
  // 外层段数会传给接收整型计数的成员函数，调用方需保证数值可表示。
  static void decode_nohead(size_t n, container_t& v,
			    ceph::buffer::ptr::const_iterator& p) {
    v.decode_nohead(n, p);
  }
};

// make sure fmt::range would not try (and fail) to treat interval_set as a range
template<typename T, template<typename, typename, typename ...> class C, bool strict>
struct fmt::is_range<interval_set<T, C, strict>, char> : std::false_type {};

// 普通类型默认不具备区间集合标记。
template <typename T>
struct is_interval_set : std::false_type {};

// 两种严格模式和不同底层映射均识别为区间集合。
template <typename T, template<typename, typename, typename ...> class C, bool strict>
struct is_interval_set<interval_set<T, C, strict>> : std::true_type {};

// 供编译期分支直接查询类型是否为区间集合。
template <typename T>
inline constexpr bool is_interval_set_v = is_interval_set<T>::value;

#undef strict_mode_assert
#endif
