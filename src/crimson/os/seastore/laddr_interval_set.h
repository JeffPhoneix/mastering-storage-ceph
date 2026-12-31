// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "crimson/os/seastore/seastore_types.h"

namespace crimson::os::seastore {
namespace details {

// this interval_set structure is copied from include/interval_set.h to allow
// use the different type for length as the laddr_t becomes struct, and avoid
// changing the behaviors of other components.
//
// The latest commit is 58860ce3f60489d258aaa10fd783e68083261937

// 用起点和长度表示互不重叠的半开区间，相邻段在插入时合并。
template<typename T, typename L, template<typename, typename, typename ...> class C = std::map>
class interval_set {
 public:
  // 以起点为有序键，值保存长度而非终点。
  using Map = C<T, L>;
  // 每个条目同时提供定位键与覆盖长度。
  using value_type = typename Map::value_type;
  // 起点类型可以是带地址单位的逻辑地址。
  using offset_type = T;
  // 长度独立表示跨度，逻辑地址实例使用字节数。
  using length_type = L;
  // 可写引用允许调整条目长度。
  using reference = value_type&;
  // 只读引用用于不改变覆盖范围的遍历。
  using const_reference = const value_type&;
  // 容器计数类型用于段数，与累计覆盖长度分开。
  using size_type = typename Map::size_type;

  class const_iterator;

  // 可写游标按起点遍历整段，不逐个地址推进。
  class iterator
  {
    public:
        // 游标距离以有符号条目数表示。
        using difference_type = ssize_t;
        // 解引用取得底层起点和长度对。
        using value_type = typename Map::value_type;
        // 指针类型沿用底层条目的键限定。
        using pointer = typename Map::value_type*;
        // 引用直接访问原条目，修改会影响集合。
        using reference = typename Map::value_type&;
        // 对通用算法声明前向遍历能力。
        using iterator_category = std::forward_iterator_tag;

        // 封装现有位置，不复制区间内容。
        explicit iterator(typename Map::iterator iter)
          : _iter(iter)
        { }

        // For the copy constructor and assignment operator, the compiler-generated functions, which
        // perform simple bitwise copying, should be fine.

        // 比较底层位置，不比较两段长度。
        bool operator==(const iterator& rhs) const {
          return (_iter == rhs._iter);
        }

        // 常用于判断是否还有区间可读。
        bool operator!=(const iterator& rhs) const {
          return (_iter != rhs._iter);
        }

        // Dereference this iterator to get a pair.
        // 返回原条目引用，避免复制键值对。
        reference operator*() const {
          return *_iter;
        }

        // Return the interval start.
        // 取得段内第一个位置。
        offset_type get_start() const {
          return _iter->first;
        }

        // Return the interval length.
        // 返回当前段跨度，不含与下一段之间的空洞。
        length_type get_len() const {
          return _iter->second;
        }

        // 起点加长度得到第一个不属于本段的位置。
        offset_type get_end() const {
          return _iter->first + _iter->second;
        }

        // Set the interval length.
        // 只改底层长度，调用方须另行维护总量和相邻边界。
        void set_len(const length_type& len) {
          _iter->second = len;
        }

        // Preincrement
        // 移到下一段并返回移动后的游标。
        iterator& operator++()
        {
          ++_iter;
          return *this;
        }

        // Postincrement
        // 后置递增保留旧位置供本次解引用。
        iterator operator++(int)
        {
          iterator prev(_iter);
          ++_iter;
          return prev;
        }

        // Predecrement
        // 前移到上一段，要求存在前驱。
        iterator& operator--()
        {
          --_iter;
          return *this;
        }

        // Postdecrement
        // 后置递减返回移动前的快照。
        iterator operator--(int)
        {
          iterator prev(_iter);
          --_iter;
          return prev;
        }

    friend class interval_set::const_iterator;

    protected:
        // 游标有效期受底层条目删除操作约束。
        typename Map::iterator _iter;
    friend class interval_set;
  };

  // 只读游标按段暴露范围，不能通过引用修改长度。
  class const_iterator
  {
    public:
        // 差值以有符号条目数表示。
        using difference_type = ssize_t;
        // 只读条目保留起点与长度两部分。
        using value_type = const typename Map::value_type;
        // 指针指向不可修改的底层条目。
        using pointer = const typename Map::value_type*;
        // 引用可直接读取原条目而不复制。
        using reference = const typename Map::value_type&;
        // 通用遍历只依赖前向迭代能力。
        using iterator_category = std::forward_iterator_tag;

        // 从只读映射位置建立区间游标。
        explicit const_iterator(typename Map::const_iterator iter)
          : _iter(iter)
        { }

        // 从可写游标转换时保留当前位置。
        const_iterator(const iterator &i)
	  : _iter(i._iter)
        { }

        // For the copy constructor and assignment operator, the compiler-generated functions, which
        // perform simple bitwise copying, should be fine.

        // 同一底层位置视为相同游标。
        bool operator==(const const_iterator& rhs) const {
          return (_iter == rhs._iter);
        }

        // 用位置差异判断是否到达终止游标。
        bool operator!=(const const_iterator& rhs) const {
          return (_iter != rhs._iter);
        }

        // Dereference this iterator to get a pair.
        // 只读返回当前起点和长度对。
        reference operator*() const {
          return *_iter;
        }

        // Return the interval start.
        // 起点属于当前半开区间。
        offset_type get_start() const {
          return _iter->first;
        }
        // 终点用于比较边界，本身不在区间内。
        offset_type get_end() const {
          return _iter->first + _iter->second;
        }

        // Return the interval length.
        // 返回当前段的覆盖长度。
        length_type get_len() const {
          return _iter->second;
        }

        // Preincrement
        // 前置递增后可立即读取下一段。
        const_iterator& operator++()
        {
          ++_iter;
          return *this;
        }

        // Postincrement
        // 返回前一位置的副本，原游标继续向后扫描。
        const_iterator operator++(int)
        {
          const_iterator prev(_iter);
          ++_iter;
          return prev;
        }

        // Predecrement
        // 此处声明返回可写游标引用，与只读游标自身类型不同。
        iterator& operator--()
        {
          --_iter;
          return *this;
        }

        // Postdecrement
        // 此重载也用可写游标保存递减前的位置。
        iterator operator--(int)
        {
          iterator prev(_iter);
          --_iter;
          return prev;
        }

    protected:
        // 底层只读游标与原映射共享条目寿命。
        typename Map::const_iterator _iter;
  };

  // 空集合的映射和累计长度都从零开始。
  interval_set() = default;
  // 接管已有映射，要求输入已满足区间约束。
  interval_set(Map&& other) {
    // 直接交换容器，不重新插入或合并各段。
    m.swap(other);
    // 由每段长度重新计算覆盖总量，空洞不计入。
    for (const auto& p : m) {
      _size += p.second;
    }
  }

  // 返回独立区间数，同样的总长度可能分成多段。
  size_type num_intervals() const
  {
    return m.size();
  }

  // 从最小起点开始可写遍历。
  iterator begin() {
    return iterator(m.begin());
  }

  // 优先返回覆盖目标的段，否则返回其后第一段。
  iterator lower_bound(T start) {
    return iterator(find_inc_m(start));
  }

  // 可写遍历的尾后位置不能解引用。
  iterator end() {
    return iterator(m.end());
  }

  // 从最小起点开始只读扫描。
  const_iterator begin() const {
    return const_iterator(m.begin());
  }

  // 只读查找同样会检查起点更早但覆盖目标的前驱。
  const_iterator lower_bound(T start) const {
    return const_iterator(find_inc(start));
  }

  // 只读查找无候选时返回此位置。
  const_iterator end() const {
    return const_iterator(m.end());
  }

  // helpers
 private:
  // 定位覆盖目标或排在目标之后的第一段。
  auto find_inc(T start) const {
    // 先按起点查找，再补查可能跨过目标的前驱。
    auto p = m.lower_bound(start);  // p->first >= start
    // 精确命中或没有前驱时无需回退。
    if (p != m.begin() &&
        (p == m.end() || p->first > start)) {
      --p;   // might overlap?
      // 前驱恰在目标处结束也不包含目标，恢复原位置。
      if (p->first + p->second <= start)
        ++p; // it doesn't.
    }
    return p;
  }

  // 为删除等操作返回可修改的覆盖段或后继。
  auto find_inc_m(T start) {
    auto p = m.lower_bound(start);
    // 仅当没有精确命中且能回退时检查左邻。
    if (p != m.begin() &&
        (p == m.end() || p->first > start)) {
      --p;   // might overlap?
      // 排他终点不算覆盖，跳过仅与目标相接的段。
      if (p->first + p->second <= start)
        ++p; // it doesn't.
    }
    return p;
  }

  // 查找可相接的候选，允许左邻的终点等于目标。
  auto find_adj(T start) const {
    auto p = m.lower_bound(start);
    // 没有同起点段时才检查已有前驱。
    if (p != m.begin() &&
        (p == m.end() || p->first > start)) {
      --p;   // might touch?
      // 只有严格留有空隙才跳回右侧候选。
      if (p->first + p->second < start)
        ++p; // it doesn't.
    }
    return p;
  }

  // 插入时优先定位可向右延长的左邻段。
  auto find_adj_m(T start) {
    auto p = m.lower_bound(start);
    // 查到尾后位置也可能与最后一段相接。
    if (p != m.begin() &&
        (p == m.end() || p->first > start)) {
      --p;   // might touch?
      // 保留终点相等的前驱，以便追加新区间。
      if (p->first + p->second < start)
        ++p; // it doesn't.
    }
    return p;
  }

  // 总长度悬殊时顺扫较小集合，在较大集合中按地址跳查交集。
  void intersection_size_asym(const interval_set &s, const interval_set &l) {
    auto ps = s.m.begin();
    // 调用方须先排除较小集合为空的情况。
    ceph_assert(ps != s.m.end());
    // 初次查找从小集合最早可能重叠的位置开始。
    auto offset = ps->first;
    bool first = true;
    // 保留上次插入位置作为有序结果的插入提示。
    auto mi = m.begin();

    // 每轮按未处理部分的起点重新定位大集合候选。
    while (1) {
      if (first)
        first = false;
      // 大集合的前驱也可能覆盖当前偏移。
      auto pl = l.find_inc(offset);
      // 大集合再无候选时后续小段均不可能相交。
      if (pl == l.m.end())
        break;
      // 跳过在当前大段开始前已经结束的所有小段。
      while (ps != s.m.end() && ps->first + ps->second <= pl->first)
        ++ps;
      // 小集合耗尽即可结束。
      if (ps == s.m.end())
        break;
      // 暂存大段排他终点，小段若跨越它就从这里续查。
      offset = pl->first + pl->second;
      // 大段已在小段之前结束时，直接跳到小段起点。
      if (offset <= ps->first) {
        offset = ps->first;
        continue;
      }

      // 完全相同的连续条目可成批复制，省去逐段裁边。
      if (*ps == *pl) {
        do {
          // 直接追加相同段并累加其完整长度。
          mi = m.insert(mi, *ps);
          _size += ps->second;
          // 两边同时推进，直到首个不同条目或任一侧耗尽。
          ++ps;
          ++pl;
        } while (ps != s.m.end() && pl != l.m.end() && *ps == *pl);
        // 小段用完后不再读取其起点。
        if (ps == s.m.end())
          break;
        // 以首个未复制的小段起点恢复查找。
        offset = ps->first;
        continue;
      }

      // 交集取较晚的起点和较早的排他终点。
      auto start = std::max<T>(ps->first, pl->first);
      auto en = std::min<T>(ps->first + ps->second, offset);
      // 两端相接不产生零长交集。
      ceph_assert(en > start);
      // 写入交段并只累计实际重叠长度。
      mi = m.emplace_hint(mi, start, en - start);
      _size += mi->second;
      // 小段先结束或同时结束时才推进，否则下轮继续匹配它的余部。
      if (ps->first + ps->second <= offset) {
        ++ps;
        // 最后一段处理完后立即退出。
        if (ps == s.m.end())
          break;
        // 下一小段仍可能落在同一个大段内。
        offset = ps->first;
      }
    }
  }

  // 两边总量相近时用两个有序游标检查每段是否被完整覆盖。
  bool subset_size_sym(const interval_set &b) const {
    auto pa = m.begin(), pb = b.m.begin();
    const auto a_end = m.end(), b_end = b.m.end();

    // 逐段验证本集合，允许对方同一段覆盖本方多段。
    while (pa != a_end && pb != b_end) {
      // 先跳过所有在待查段之前结束的候选。
      while (pb->first + pb->second <= pa->first) {
        ++pb;
        // 本方仍有待查段而对方已耗尽，包含关系不成立。
        if (pb == b_end)
          return false;
      }

      // 连续完全相同的段可同步跳过。
      if (*pa == *pb) {
        do {
          ++pa;
          ++pb;
        } while (pa != a_end && pb != b_end && *pa == *pb);
        continue;
      }

      // interval begins before other
      // 本段起点更早时，左端已落在覆盖范围外。
      if (pa->first < pb->first)
        return false;
      // interval is longer than other
      // 本段终点越过候选时，不能跨越空洞拼成连续覆盖。
      if (pa->first + pa->second > pb->first + pb->second)
        return false;

      // 保留仍可能覆盖下一段的对方游标。
      ++pa;
    }

    // 只有本方全部验证完才算子集。
    return pa == a_end;
  }

 public:
  // 总长度相同仍需核对实际各段的位置和长度。
  bool operator==(const interval_set& other) const {
    return _size == other._size && m == other.m;
  }

  // 返回覆盖长度之和，不计空洞也不表示条目数。
  uint64_t size() const {
    return _size;
  }

  // 编码空间按底层映射估算，累计值可从条目重建。
  void bound_encode(size_t& p) const {
    denc_traits<Map>::bound_encode(m, p);
  }
  // 将带条目数的映射写入连续追加器。
  void encode(ceph::buffer::list::contiguous_appender& p) const {
    denc(m, p);
  }
  // 从连续缓冲区恢复映射，再重建派生的总长度。
  void decode(ceph::buffer::ptr::const_iterator& p) {
    denc(m, p);
    // 先丢弃旧总量，逐段累加解码后的长度。
    _size = 0;
    for (const auto& p : m) {
      _size += p.second;
    }
  }
  // 从缓冲链游标读取相同的映射表示。
  void decode(ceph::buffer::list::iterator& p) {
    denc(m, p);
    // 每次解码都从零累计，不能叠加对象原有总量。
    _size = 0;
    for (const auto& p : m) {
      _size += p.second;
    }
  }

  // 外层已记录段数时省略映射头。
  void encode_nohead(ceph::buffer::list::contiguous_appender& p) const {
    denc_traits<Map>::encode_nohead(m, p);
  }
  // 按外层指定的条目数读取无头表示。
  void decode_nohead(int n, ceph::buffer::ptr::const_iterator& p) {
    denc_traits<Map>::decode_nohead(n, m, p);
    // 无头格式同样没有保存总覆盖长度，需重新求和。
    _size = 0;
    for (const auto& p : m) {
      _size += p.second;
    }
  }

  // 同时清空区间索引和累计长度。
  void clear() {
    m.clear();
    _size = 0;
  }

  // 检查单点归属，命中时可按需返回所在整段的起点和长度。
  bool contains(T i, T *pstart=0, L *plen=0) const {
    // 查找可能覆盖该点的段，结果也可能只是后继。
    auto p = find_inc(i);
    // 尾后位置表示没有剩余候选。
    if (p == m.end()) return false;
    // 候选起点更大说明查询点落在空洞里。
    if (p->first > i) return false;
    // 排除恰好位于终点或更远的位置。
    if (p->first+p->second <= i) return false;
    ceph_assert(p->first <= i && p->first+p->second > i);
    // 只在命中且提供输出地址时写回整段起点。
    if (pstart)
      *pstart = p->first;
    // 长度输出独立可选，返回整段而非从查询点算起的余量。
    if (plen)
      *plen = p->second;
    return true;
  }
  // 要求单段覆盖整个请求，即使长度为零也先验证起点归属。
  bool contains(T start, L len) const {
    // 从请求起点寻找唯一可能包含整段的候选。
    auto p = find_inc(start);
    // 没有候选就无法覆盖起点。
    if (p == m.end()) return false;
    // 后继段不能覆盖其前面的空洞。
    if (p->first > start) return false;
    // 候选终点必须严格晚于请求起点。
    if (p->first+p->second <= start) return false;
    ceph_assert(p->first <= start && p->first+p->second > start);
    // 两个排他终点可以相等，只有请求越界才失败。
    if (p->first+p->second < start+len) return false;
    return true;
  }
  // 用交集是否非空判断正长度请求与集合是否重叠。
  bool intersects(T start, L len) const {
    interval_set a;
    // 临时集合只放请求段，沿用插入的正长度约束。
    a.insert(start, len);
    interval_set i;
    // 仅相邻而没有公共跨度时交集为空。
    i.intersection_of( *this, a );
    if (i.empty()) return false;
    return true;
  }

  // outer range of set
  // 以是否存在条目判断集合为空。
  bool empty() const {
    return m.empty();
  }
  // 非空集合的最小起点就是整体左边界。
  offset_type range_start() const {
    ceph_assert(!empty());
    auto p = m.begin();
    return p->first;
  }
  // 最后一段的排他终点给出整体右界，中间仍可能有空洞。
  offset_type range_end() const {
    ceph_assert(!empty());
    auto p = m.rbegin();
    return p->first + p->second;
  }

  // interval start after p (where p not in set)
  // 查询点必须在集合外，此时查找结果只可能是严格后继或尾后位置。
  bool starts_after(T i) const {
    ceph_assert(!contains(i));
    auto p = find_inc(i);
    // 已越过最后一段时没有后继。
    if (p == m.end()) return false;
    return true;
  }
  // 调用方还需保证后继存在，函数直接读取它的起点。
  offset_type start_after(T i) const {
    ceph_assert(!contains(i));
    auto p = find_inc(i);
    return p->first;
  }

  // interval end that contains start
  // 已知起点在集合内，返回该连续覆盖段的排他终点。
  offset_type end_after(T start) const {
    ceph_assert(contains(start));
    auto p = find_inc(start);
    return p->first+p->second;
  }

  // 单值插入使用一个长度单位，仍要求与已有范围不重叠。
  void insert(T val) {
    insert(val, 1);
  }

  // 插入未覆盖的新段，可选输出返回与左右邻居合并后的完整范围。
  void insert(T start, L len, T *pstart=0, L *plen=0) {
    //cout << "insert " << start << "~" << len << endl;
    // 不允许零长段，调用方还须保证新范围没有重叠。
    ceph_assert(len > 0);
    // 只增加新覆盖的长度，原有邻段已经计入。
    _size += len;
    // 查找时保留恰好相接的左邻，优先尝试从左侧扩展。
    auto p = find_adj_m(start);
    // 没有相接的左邻或后继时直接建立独立段。
    if (p == m.end()) {
      m[start] = len;                  // new interval
      // 无需合并时按需返回原起点和长度。
      if (pstart)
	*pstart = start;
      if (plen)
	*plen = len;
    } else {
      // 候选位于左侧时，它只能与新段相接或覆盖新起点。
      if (p->first < start) {

        // 左邻跨过新起点属于重叠插入，直接终止。
        if (p->first + p->second != start) {
          //cout << "p is " << p->first << "~" << p->second << ", start is " << start << ", len is " << len << endl;
          ceph_abort();
        }

        // 相接时沿用左邻的键并延长它。
        p->second += len;               // append to end

        // 再检查右邻，新增段可能正好填满两段之间的空洞。
        auto n = p;
        ++n;
	// 扩展后的起点取原左邻起点。
	if (pstart)
	  *pstart = p->first;
        // 只在新段终点等于右邻起点时把三段连成一段。
        if (n != m.end() &&
            start+len == n->first) {   // combine with next, too!
          // 右邻长度并入左侧，整体覆盖总量不再增加。
          p->second += n->second;
	  // 按需报告包含右邻的最终长度。
	  if (plen)
	    *plen = p->second;
          // 擦掉已被吸收的右邻，避免同一范围保留两份条目。
          m.erase(n);
        } else {
	  // 未接上右邻时只返回左侧扩展后的长度。
	  if (plen)
	    *plen = p->second;
	}
      } else {
        // 只与右邻相接时需要把有序键前移到新起点。
        if (start+len == p->first) {
	  // 按需输出前移后的起点及两段合计长度。
	  if (pstart)
	    *pstart = start;
	  if (plen)
	    *plen = len + p->second;
	  // 擦除旧键前暂存右邻长度，擦除后原游标失效。
	  L psecond = p->second;
          m.erase(p);
          // 用更早的起点重新建立合并条目。
          m[start] = len + psecond;  // append to front
        } else {
          // 既不相接也不在左侧时，必须与后继严格分离。
          ceph_assert(p->first > start+len);
	  // 独立段的输出与输入范围相同。
	  if (pstart)
	    *pstart = start;
	  if (plen)
	    *plen = len;
          // 在空洞中增加独立条目。
          m[start] = len;              // new interval
        }
      }
    }
  }

  // 映射和覆盖总量必须一起交换，保持两边计量一致。
  void swap(interval_set& other) {
    m.swap(other.m);
    std::swap(_size, other._size);
  }

  // 按游标整段删除，在游标失效之前扣除其长度。
  void erase(const iterator &i) {
    _size -= i.get_len();
    m.erase(i._iter);
  }

  // 单值删除沿用完整包含检查。
  void erase(T val) {
    erase(val, 1);
  }

  // 从一个已有段内挖去指定范围，回调可分别接走左右残段。
  void erase(T start, L len,
    std::function<bool(T, L)> claim = {}) {
    // 定位覆盖删除起点的可写条目。
    auto p = find_inc_m(start);

    // 先扣除明确删除的长度，回调接走的部分另计。
    _size -= len;

    // 要求确有覆盖段，不能从空洞或尾后位置开始删除。
    ceph_assert(p != m.end());
    ceph_assert(p->first <= start);

    // 先计算保留前缀，再校验请求没有跨出该段。
    L before = start - p->first;
    ceph_assert(p->second >= before+len);
    // 修改原条目前算好剩余后缀长度。
    L after = p->second - before - len;
    // 有前缀时原起点可能继续使用。
    if (before) {
      // 回调返回真表示接管前缀，集合须同时扣减并移除旧键。
      if (claim && claim(p->first, before)) {
	_size -= before;
	m.erase(p);
      } else {
	// 无回调或未接管时，把旧段截短为前缀。
	p->second = before;        // shorten bit before
      }
    } else {
      // 删除从段首开始时旧键不再对应任何剩余部分。
      m.erase(p);
    }
    // 只有删除终点之后还剩内容时才处理后缀。
    if (after) {
      // 后缀独立询问回调，接管时只需扣减剩余计量。
      if (claim && claim(start + len, after)) {
	_size -= after;
      } else {
	// 未被接走的后缀从删除范围的排他终点重新建段。
	m[start + len] = after;
      }
    }
  }

  // 逐段做严格减法，要求输入中的每一段都已被本集合覆盖。
  void subtract(const interval_set &a) {
    for (const auto& [start, len] : a.m) {
      // 每次删除都可能把原段拆为两段。
      erase(start, len);
    }
  }

  // 批量插入要求两集合不重叠，允许在边界相接。
  void insert(const interval_set &a) {
    for (const auto& [start, len] : a.m) {
      // 每一段都沿用单次插入的邻接合并规则。
      insert(start, len);
    }
  }


  // 用两个输入重建交集，输出不得与任一输入共用对象。
  void intersection_of(const interval_set &a, const interval_set &b) {
    // 清空结果前先排除别名，防止提前销毁输入。
    ceph_assert(&a != this);
    ceph_assert(&b != this);
    clear();

    const interval_set *s, *l;

    // 按总覆盖长度区分大小集合，段数不参与选择。
    if (a.size() < b.size()) {
      s = &a;
      l = &b;
    } else {
      s = &b;
      l = &a;
    }

    // 较小集合为空时交集已为空，也避免后续除零。
    if (!s->size())
      return;

    /*
     * Use the lower_bound algorithm for larger size ratios
     * where it performs better, but not for smaller size
     * ratios where sequential search performs better.
     */
    // 长度相差至少十倍时改用跳查，减少对大集合的顺序遍历。
    if (l->size() / s->size() >= 10) {
      intersection_size_asym(*s, *l);
      return;
    }

    // 其余情况从两侧首段开始同步扫描。
    auto pa = a.m.begin();
    auto pb = b.m.begin();
    // 结果按起点递增写入，保留前一次插入位置。
    auto mi = m.begin();

    // 任一输入耗尽后都不会再产生交集。
    while (pa != a.m.end() && pb != b.m.end()) {
      // passing?
      // 左段在右段开始前结束或仅相接，只推进左侧。
      if (pa->first + pa->second <= pb->first)
        { pa++;  continue; }
      // 右段在左段开始前结束或仅相接，只推进右侧。
      if (pb->first + pb->second <= pa->first)
        { pb++;  continue; }

      // 连续相同的区间可整段拷贝，同时推进两边。
      if (*pa == *pb) {
        do {
          // 每个共同段只插入并计量一次。
          mi = m.insert(mi, *pa);
          _size += pa->second;
          ++pa;
          ++pb;
        } while (pa != a.m.end() && pb != b.m.end() && *pa == *pb);
        continue;
      }

      // 不完全相同时截取两个半开范围的公共部分。
      T start = std::max(pa->first, pb->first);
      T en = std::min(pa->first+pa->second, pb->first+pb->second);
      // 先前已跳过相邻和分离情况，交段必须有正长度。
      ceph_assert(en > start);
      // 用终点减起点得到长度，计入结果总量。
      mi = m.emplace_hint(mi, start, en - start);
      _size += mi->second;
      // 先耗尽右段时保留左段，以便与后续右段继续求交。
      if (pa->first+pa->second > pb->first+pb->second)
        pb++;
      else
        // 左段先结束或两端相等时推进左侧。
        pa++;
    }
  }
  // 原地求交先把原内容移到独立输入，避免清空结果时一并丢失。
  void intersection_of(const interval_set& b) {
    interval_set a;
    swap(a);
    // 用移出的旧集合和另一集合重建当前对象。
    intersection_of(a, b);
  }

  // 用两个独立输入构造并集，避免重叠部分被重复计量。
  void union_of(const interval_set &a, const interval_set &b) {
    // 结果会被清空，两个输入都不能引用结果对象。
    ceph_assert(&a != this);
    ceph_assert(&b != this);
    clear();

    //cout << "union_of" << endl;

    // a
    // 以第一份映射及对应覆盖总量作为起点。
    m = a.m;
    _size = a._size;

    // - (a*b)
    interval_set ab;
    // 求出直接插入第二份集合会重复覆盖的部分。
    ab.intersection_of(a, b);
    // 先从第一份中挖去共有区间，使剩余范围与第二份互斥。
    subtract(ab);

    // + b
    // 整体加入第二份，插入逻辑会重新连接相邻段。
    insert(b);
    return;
  }
  // 原地求并时用临时对象保存原映射及其总量。
  void union_of(const interval_set &b) {
    interval_set a;
    swap(a);
    // 将旧值作为第一个输入，结果仍写回当前集合。
    union_of(a, b);
  }
  // 新段可能与现有范围重叠时，借助并集插入。
  void union_insert(T off, L len) {
    interval_set a;
    // 先把单段建成独立集合，避免直接触发重叠插入检查。
    a.insert(off, len);
    // 求并时只增加此前未覆盖的部分。
    union_of(a);
  }

  // 判断本集合的每个连续区间是否都被另一集合完整覆盖。
  bool subset_of(const interval_set &big) const {
    // 空集合是任意集合的子集。
    if (!size())
      return true;
    // 总量更大时不可能被包含，也排除了对方为空的情形。
    if (size() > big.size())
      return false;
    // 最右端超出对方范围即可判否，反向成立仍需检查内部空洞。
    if (range_end() > big.range_end())
      return false;

    /*
     * Use the lower_bound algorithm for larger size ratios
     * where it performs better, but not for smaller size
     * ratios where sequential search performs better.
     */
    // 总量差不到十倍时同步顺扫两个集合。
    if (big.size() / size() < 10)
      return subset_size_sym(big);

    // 总量悬殊时逐段在大集合定位，避免遍历无关范围。
    for (const auto& [start, len] : m) {
      // 任一段只有部分覆盖即可提前判否。
      if (!big.contains(start, len)) return false;
    }
    return true;
  }

  /*
   * build a subset of @other, starting at or after @start, and including
   * @len worth of values, skipping holes.  e.g.,
   *  span_of([5~10,20~5], 8, 5) -> [8~2,20~3]
   */
  // 从指定位置起按实际覆盖长度截取，跳过空洞，来源不足时只保留可得部分。
  void span_of(const interval_set &other, T start, L len) {
    // 先清空输出，因此来源必须是另一对象。
    clear();
    // 首段可能跨过起点，也可能位于起点之后。
    auto p = other.find_inc(start);
    // 起点之后再无覆盖时返回空结果。
    if (p == other.m.end())
      return;
    // 首段从起点之前开始，只能使用它的后半部分。
    if (p->first < start) {
      // 防御性排除已经结束的段，正常查找已跳过这类候选。
      if (p->first + p->second < start)
	return;
      // 首段余量不足时先取到段尾。
      if (p->first + p->second < start + len) {
	// 扣去起点之前的部分才是可用长度。
	L howmuch = p->second - (start - p->first);
	// 记录首段尾部并把剩余需求带到下一段。
	insert(start, howmuch);
	len -= howmuch;
	p++;
      } else {
	// 首段已足够时精确截取所需长度并结束。
	insert(start, len);
	return;
      }
    }
    // 后续按整段推进，跨段空洞不抵扣所需长度。
    while (p != other.m.end() && len > 0) {
      // 当前段不够时全部取走，减去实际取得的长度。
      if (p->second < len) {
	insert(p->first, p->second);
	len -= p->second;
	p++;
      } else {
	// 最后一段只取所需前缀，防止多取。
	insert(p->first, len);
	return;
      }
    }
  }

  /*
   * Move contents of m into another Map. Use that instead of
   * encoding interval_set into bufferlist then decoding it back into Map.
   */
  // 仅允许从右值移出底层映射，原对象的累计值不会在此重算。
  Map detach() && {
    return std::move(m);
  }

private:
  // data
  // 缓存各段长度之和，逻辑地址集合中按字节累计。
  uint64_t _size = 0;
  // 有序键是起点，值为跨度，查找前驱依赖区间互不重叠。
  Map m;   // map start -> len
};
} // namespace details
// 对象数据边界检查用逻辑地址定位，以区的字节长度验证请求范围。
using laddr_interval_set_t = details::interval_set<laddr_t, extent_len_t>;
} // namespace crimson::os::seastore
