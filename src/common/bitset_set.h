// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/* The standard bitset library does not behave like a "std::set", making it
 * hard to use as a drop-in replacement. This templated class is intended to
 * behave like a std::set() with the restriction that it can only store values
 * less than N. The contents is stored as a bitset for efficiency and there are
 * some extensions (such as insert_range) that exploit the implementation,
 * however the main intent is that this is a drop-in replacement for std::set.
 *
 * The Key must cast to/from int8_t unambiguously and support the pre-increment
 * operator.
 */

#pragma once
#include <cstdint>
#include <fmt/ranges.h>

#include "common/fmt_common.h"
#include "include/buffer.h"
#include "include/denc.h"

// 键和整数必须能相互显式构造，便于在分片编号和位位置间转换。
template<typename KeyT, typename IntT>
concept ExplicitlyCastableToOrFrom = requires(KeyT key, IntT v) { IntT(key); KeyT(v); };

// 固定容量按完整的六十四位字划分，每一位只表示一个键是否存在。
template<size_t NumBitsV, typename KeyT>
requires(ExplicitlyCastableToOrFrom<KeyT, int> && NumBitsV % (sizeof(uint64_t) * CHAR_BIT) == 0 && NumBitsV > 0)
class bitset_set {
  // 用字宽把全局编号拆成数组下标与字内偏移。
  static constexpr const inline size_t bits_per_uint64_t = sizeof(uint64_t) * CHAR_BIT;
  // 字数由模板参数确定，编解码双方必须选用相同容量。
  static constexpr const inline size_t word_count = NumBitsV / bits_per_uint64_t;
  // 有效编号从零开始，严格小于位数上限。
  static constexpr const inline size_t max_bits = NumBitsV;

  // end_pos is permitted to wrap (e.g  for int8_t: NumBitsV=128 -> end_pos=-128 )
  // 容量转回窄键可能回绕，尾标记只能用来判等，不能拿来访问数组。
  static constexpr const inline KeyT end_pos = static_cast<KeyT>(max_bits);

  // Not possible to create a non-const iterator!
 public:
  // 只读游标按编号递增枚举置位的键，无法通过引用改变集合成员。
  class const_iterator {
    // 借用源集合以便前进时读取后续字。
    const bitset_set *set;
    // 当前位置本身就是解引用返回的键，也可取尾标记。
    KeyT pos;

   public:
    // 迭代值为只读键，位图中并无独立键对象。
    using value_type = const KeyT;
    // 用有符号类型表示迭代距离。
    using difference_type = std::int64_t;
    // 指针只允许读取游标提供的键。
    using pointer = const value_type *;
    // 引用依附于游标中保存的位置。
    using reference = const value_type &;
    // 向算法声明按键递增的前向遍历能力。
    using iterator_category = std::forward_iterator_tag;

    // 默认游标未绑定集合，不能据此访问位图。
    const_iterator() : set(nullptr), pos(0) {
    }

    // 将字下标和位偏移合成的全局位置转回键。
    const_iterator(const bitset_set *_set, size_t _pos) : set(_set), pos(_pos) {
    }

    // 已知键时直接定位，不额外验证该位是否存在。
    const_iterator(const bitset_set *_set, KeyT _pos) : set(_set), pos(_pos) {
    }

    // 从尾标记开始寻找最小键，空集合保持尾位置。
    const_iterator(const bitset_set *_set) : set(_set), pos(end_pos) {
      // 按低编号到高编号逐字扫描，找到首个非零字即可停止。
      for (size_t i = 0; i < word_count; ++i) {
        // 尾零数给出最低置位的位置，全零字返回字宽。
        size_t p = std::countr_zero(set->words[i]);
        // 只有实际置位时才把局部位号换算成全局键。
        if (p != bits_per_uint64_t) {
          pos = (i * bits_per_uint64_t) + p;
          break;
        }
      }
    }

    // 从当前键之后查找下一处置位，跨字时跳过连续空字。
    const_iterator &operator++() {
      uint64_t v;
      // 先提升为整数再加一，避免最后一个窄键提前回绕。
      size_t i = (int(pos) + 1) / bits_per_uint64_t;
      int bit = (int(pos) + 1) % bits_per_uint64_t;
      // 逐字尝试，达到固定字数时结束遍历。
      while (i < word_count) {
        // 上一轮未命中时尾零数等于字宽，本轮应直接检查整个新字。
        if (bit == bits_per_uint64_t) {
          v = set->words[i];
        } else {
          // 屏蔽起始位之前的键，防止再次返回当前键。
          v = set->words[i] & -1ULL << bit;
        }
        // 复用位偏移变量保存尾零数，供本轮定位或下一轮跨字判断。
        bit = std::countr_zero(v);
        // 找到候选就更新全局位置并立即返回。
        if (bit != bits_per_uint64_t) {
          pos = (i * bits_per_uint64_t) + bit;
          return *this;
        }
        ++i;
      }
      // 所有后续字均无候选时转入统一尾标记。
      pos = end_pos;
      return *this;
    }

    // 后置递增先保留原位置，当前游标仍走同一跨字搜索。
    const_iterator operator++(int) {
      const_iterator tmp(*this);
      ++(*this);
      return tmp;
    }

    // 判等只比较编号，调用方应在同一集合内比较。
    bool operator==(const const_iterator &rhs) const {
      return int(pos) == int(rhs.pos);
    }

    // 不等关系同样不区分两个集合的身份。
    bool operator!=(const const_iterator &rhs) const {
      return !operator==(rhs);
    }

    // 返回游标内部位置的引用，前进后该位置会改变。
    const KeyT &operator*() const {
      return pos;
    }
  };

  static_assert(std::input_or_output_iterator<const_iterator>);

 private:
  // 低下标字存放小编号，每个键最多占一位。
  std::array<uint64_t, word_count> words;
  // 尾游标绑定本对象，复制位图时不能照搬源指针。
  const_iterator _end;

 public:

  // 先经有符号八位数转换，负分片编号转成大的无符号数以便排除。
  static unsigned int unsigned_cast(KeyT const k) {
    int8_t i = static_cast<int8_t>(k);
    return static_cast<unsigned int>(i);
  }

  /** default constructor */
  // 绑定自己的尾标记后清零全部成员位。
  bitset_set() : _end(this, end_pos) {
    clear();
  }

  /** Copy constructor */
  // 复制内容但重新绑定尾游标，避免依赖源对象的寿命。
  bitset_set(const bitset_set &other) : _end(this, end_pos) {
    copy(other);
  }

  /** Move constructor (copies) */
  // 固定数组没有可接管的独立存储，移动构造仍复制各字。
  bitset_set(bitset_set &&other) noexcept : bitset_set(other) {
  }

  /** Construct from compatible iterators */
  // 从空集合开始消费半开输入范围。
  template<class InputIt>
  bitset_set(const InputIt first, const InputIt last) : bitset_set() {
    // 每个输入先构造成键，重复编号不增加成员数。
    for (InputIt it = first; it != last; ++it) {
      emplace(*it);
    }
  }

  /** Constructor for initializer lists (mini_flat_map{1,2}) */
  // 初始化列表复用逐键插入路径。
  bitset_set(const std::initializer_list<KeyT> init)
    : bitset_set(init.begin(), init.end()) {
  }

  /** Convenience utility for converting from a std::set */
  // 从有序键集合读取成员，内部只保存位位置。
  bitset_set(const std::set<KeyT> &std_set)
    : bitset_set(std_set.begin(), std_set.end()) {
  }

  /** Convenience utility for converting from a std::set<int> */
  // 整数输入逐项构造目标键，调用方须保证编号可表示。
  bitset_set(const std::set<int> &std_set)
    : bitset_set(std_set.begin(), std_set.end()) {
  }

  /** insert k into set.  */
  // 把有效编号对应的位设为一，重复设置不会改变其他键。
  void insert(const KeyT k) {
    // 写入前断言转换后的下标未越界且原编号非负。
    ceph_assert( unsigned_cast(k) < max_bits);
    ceph_assert(int(k) >= 0);
    // 商选择存储字，余数决定单比特掩码。
    words[int(k) / bits_per_uint64_t] |= 1ULL << (int(k) % bits_per_uint64_t);
  }

  /** insert k into set.  */
  // 将另一集合的全部成员并入当前集合。
  void insert(const bitset_set &other) {
    // 逐字按位或，原有成员保持置位。
    for (unsigned i = 0; i < word_count; ++i) {
      words[i] |= other.words[i];
    }
  }

  /* Emplace key. Unusually this is LESS efficient than insert, since the key
   * must be constructed, so the int value can be inserted.  The key is
   * immediately discarded.
   *
   * It is provided for compatibility with std::set,
   *
   * Where possible, insert should be used rather than emplace.
   */
  // 构造临时键并同时返回其位置和是否新增。
  template<class... Args>
  std::pair<const_iterator, bool> emplace(Args &&... args) {
    const KeyT k(args...);
    // 先查存在性，只有原位为零时才写入。
    bool add = !contains(k);
    if (add) {
      insert(k);
    }
    // 重复键也返回有效位置，但新增标志为假。
    return std::make_pair(const_iterator(this, k), add);
  }

  /** erase key from set. Unlike std::set does not return anything */
  // 删除单键时保留同字内的其余成员。
  void erase(const KeyT k) {
    // 与插入一样要求合法编号，越界并非静默忽略。
    ceph_assert(unsigned_cast(k) < max_bits);
    ceph_assert(int(k) >= 0);
    // 对目标位取反掩码，删除原本不存在的键也保持为零。
    words[int(k) / bits_per_uint64_t] &= ~(1ULL << (int(k) % bits_per_uint64_t));
  }

  /** Efficiently insert a range of values. When N is small, this is
   * essentially an O(1) algorithm, although technically it is O(N)
   */
  // 批量置位半开范围，起点须有效，长度须非负，右端不得超过容量。
  void insert_range(const KeyT start, int length) {
    unsigned start_word = int(start) / bits_per_uint64_t;
    // This is not an off-by-one error. Conventionally this would have length
    // - 1, but the logic below is simpler with it as follows.
    // 用排他右端定位末字，整字对齐时该字无需设置任何位。
    unsigned end_word = (int(start) + length) / bits_per_uint64_t;
    // 允许右端指向数组之后的首字，此断言没有逐位验证范围。
    ceph_assert(end_word < word_count + 1);

    // 同字范围只需生成连续低位再移到起点。
    if (start_word == end_word) {
      words[start_word] |=
        ((1ULL << length) - 1) << (int(start) % bits_per_uint64_t);
    } else {
      // 跨字时首字只设置从起点到最高位的部分。
      words[start_word] |= -1ULL << (int(start) % bits_per_uint64_t);
      // 每个完整覆盖的中间字直接填满。
      while (++start_word < end_word) {
        words[start_word] = -1ULL;
      }
      // 末字仍在数组内时只补右端之前的低位，恰好对齐时掩码为零。
      if (end_word < word_count) {
        words[end_word] |=
          (1ULL << ((int(start) + length) % bits_per_uint64_t)) - 1;
      }
    }
  }

  /** Efficiently erase a range of values. When N is small, this is
   * essentially an O(1) algorithm, although technically it is O(N)
   */
  // 按半开范围清位，调用者需保证起点、长度及右端合法。
  void erase_range(const KeyT start, int length) {
    unsigned start_word = int(start) / bits_per_uint64_t;
    // This is not an off-by-one error. Conventionally this would have length
    // - 1, but the logic below is simpler with it as follows.
    // 末字下标由排他右端计算，可能正好等于字数。
    unsigned end_word = (int(start) + length) / bits_per_uint64_t;
    ceph_assert(end_word < word_count + 1);

    // 同字时反转连续掩码，保留范围两侧的位。
    if (start_word == end_word) {
      words[start_word] &=
        ~(((1ULL << length) - 1) << (int(start) % bits_per_uint64_t));
    } else {
      // 跨字时首字仅保留起点以下的位。
      words[start_word] &= ~(-1ULL << (int(start) % bits_per_uint64_t));
      // 依次清空完全落入范围的中间字。
      while (++start_word < end_word) {
        words[start_word] = 0;
      }
      // 排他右端未越过数组时才访问末字，保留右端及更高的位。
      if (end_word < word_count) {
      words[end_word] &=
          ~((1ULL << ((int(start) + length) % bits_per_uint64_t)) - 1);
      }
    }
  }

  /** Clear all entries from list */
  // 逐字清零即可移除所有成员，尾标记无需改变。
  void clear() {
    for (size_t i = 0; i < word_count; ++i) {
      words[i] = 0;
    }
  }

  /** @return true if there are no keys in the container */
  // 判断是否没有任何分片，无需先统计全部成员。
  bool empty() const {
    bool empty = true;
    // 从低字开始扫描，遇到一个非零字即可提前结束。
    for (size_t i = 0; i < word_count; ++i) {
      if (words[i] != 0) {
        empty = false;
        break;
      }
    }
    return empty;
  }

  /** @return true if the container contains Key k. */
  // 查询键是否存在，允许探测经转换后落在容量外的编号。
  bool contains(KeyT k) const {
    // 先排除越界编号，避免访问不存在的存储字。
    if (unsigned_cast(k) >= max_bits) {
      return false;
    }
    // 只检查目标位，其他分片的状态不影响结果。
    return (words[int(k) / bits_per_uint64_t]
      & 1ULL << (int(k) % bits_per_uint64_t));
  }

  /** @return the count of matching keys in the container. Either returns 0 or 1
   */
  // 每个编号只有一位，匹配次数只能是零或一。
  int count(KeyT k) const {
    return contains(k) ? 1 : 0;
  }

  /** @return a const_iterator to the specified key, or end if it does not
   * exist.  O(1) complexity.
   */
  // 按键直接定位，缺失时不搜索相邻的置位。
  const_iterator find(const KeyT &k) const {
    // 已知目标位存在即可构造指向该编号的游标。
    if (contains(k)) {
      return const_iterator(this, k);
    }
    return end();
  }

  /** @return a const_iterator to the nth key or end if it does not exist.
   *
   * This is called "find_nth" rather an overloading find, as its clearer
   * what it is doing find(4) may imply "find(Key(4))"
   */
  // 按从零开始的成员序号查找，空位不计入序号。
  const_iterator find_nth(unsigned int n) const {
    // 从低字开始统计每个字实际容纳的成员数。
    for (size_t i = 0; i < word_count; ++i) {
      unsigned int bits_set = std::popcount(words[i]);
      // 当前字的置位数大于剩余序号时，目标一定在本字内。
      if (bits_set > n) {
        uint64_t tmp = words[i];
        // This could be optimised with BMI _pdep_u64
        // 在副本上依次去掉较小的成员，原集合保持不变。
        for (unsigned int j = 0; j < n; ++j) {
          // This clears the least significant bit that is set to 1.
          tmp &= tmp - 1;
        }
        // 剩余最低置位加上前面整字的宽度就是目标键。
        return const_iterator(this,
          std::countr_zero(tmp) + i * bits_per_uint64_t);
      }
      // 跳过整个字时只扣除存在的键数。
      n -= bits_set;
    }
    // 全部成员都已跳过，所求序号超出范围。
    return end();
  }

  /** @return number of keys in the container. O(1) complexity on most
   * modern CPUs.
   */
  // 通过统计置位数量计算实际成员数。
  size_t size() const {
    size_t count = 0;
    // 每个字贡献其置位数，无需逐个构造键。
    for (size_t i = 0; i < word_count; ++i) {
      count += std::popcount(words[i]);
    }
    return count;
  }

  /** @return maximum size of set  */
  // 返回可表示的位数上限，与当前成员数无关。
  constexpr size_t max_size() const {
    return max_bits;
  }

  /** Utility for encode/decode to allow serialisations */
  // 将各字的变长编码空间上界累加到调用方已有预算。
  void bound_encode(size_t &p) const {
    // 每个存储字都有独立编码，即使为零也占用空间。
    for (size_t i = 0; i < word_count; ++i) {
      denc_varint(words[i], p);
    }
  }

  /** Utility for encode/decode to allow serialisations */
  // 按下标从低到高追加变长整数，不另写成员数。
  void encode(ceph::buffer::list::contiguous_appender &bl) const {
    // 连续写入器依次接收完整位图中的每个字。
    for (size_t i = 0; i < word_count; ++i) {
      denc_varint(words[i], bl);
    }
  }

  /** Utility for encode/decode to allow serialisations */
  // 从缓冲区当前位置按相同字数恢复位图。
  void decode(ceph::buffer::ptr::const_iterator &bp) {
    // 逐字覆盖原值，后续读取失败时已改写的字不会回滚。
    for (size_t i = 0; i < word_count; ++i) {
      denc_varint(words[i], bp);
    }
  }

  /** @return begin const_iterator. There is no non-const iterator */
  // 构造首游标时搜索最低置位，空集直接得到尾位置。
  const_iterator begin() const {
    return const_iterator(this);
  }

  /** @return begin const_iterator. There is no non-const iterator */
  // 常量入口复用同一首位搜索。
  const_iterator cbegin() const {
    return begin();
  }

  /** @return begin const_iterator. There is no non-const iterator */
  // 返回预先构造的尾标记，无需重新扫描。
  const_iterator end() const {
    return _end;
  }

  /** @return begin const_iterator. There is no non-const iterator */
  // 只读遍历也使用本集合绑定的尾位置。
  const_iterator cend() const {
    return _end;
  }

  /** Utility for implemting copy operators.  Not intented to be used
   * externally, although it is safe to do so
   */
  // 仅复制成员位，目标的尾游标保持原绑定。
  void copy(const bitset_set &other) {
    // 按相同下标覆盖全部字，源中的零位也会清除目标原有成员。
    for (size_t i = 0; i < word_count; ++i) {
      words[i] = other.words[i];
    }
  }

  /** Assign-with-copy operator */
  // 复制赋值保留目标对象身份。
  bitset_set &operator=(const bitset_set &other) {
    // 自赋值时无需重复写入存储字。
    if (&other != this) {
      copy(other);
    }
    return *this;
  }

  /** Assign with move operator */
  // 移动赋值同样复制位图，不清空源集合。
  bitset_set &operator=(bitset_set &&other) noexcept {
    // 源与目标相同时直接保留当前状态。
    if (&other != this) {
      copy(other);
    }
    return *this;
  }

  /** Swap contents with other. */
  // 交换两个集合的成员，不交换绑定对象的尾标记。
  void swap(bitset_set &other) noexcept {
    // 逐字交换对应编号段，固定容量无需重新分配。
    for (size_t i = 0; i < word_count; ++i) {
      uint64_t tmp = other.words[i];
      other.words[i] = words[i];
      words[i] = tmp;
    }
  }

  /** Returns true if other contains a subset of the keys in this container.
   *
   * Useful to replace std::includes if comparing complete sets
   */
  // 检查另一集合要求的每个键是否都在本集合中。
  bool includes(const bitset_set &other) const {
    // 逐字求交，若有任何要求位被清掉即可判定不包含。
    for (size_t i = 0; i < word_count; ++i) {
      if ((words[i] & other.words[i]) != other.words[i]) {
        return false;
      }
    }
    return true;
  }

  /** Standard copy operator */
  // 比较全部成员位，不比较各自的尾游标。
  friend bool operator==(const bitset_set &lhs, const bitset_set &rhs) {
    // 任一对应字不同就存在只属于一侧的键。
    for (size_t i = 0; i < word_count; ++i) {
      if (lhs.words[i] != rhs.words[i]) {
        return false;
      }
    }
    return true;
  }

  /** Standard ostream operator */
  friend std::ostream &operator<<(std::ostream &lhs, const bitset_set &rhs) {
    unsigned int c = 0;
    lhs << "{";
    for (auto &&k : rhs) {
      lhs << k;
      c++;
      if (c < rhs.size()) {
        lhs << ",";
      }
    }
    lhs << "}";
    return lhs;
  }

  std::string fmt_print() const
  requires fmt::formattable<KeyT> {
    std::string s = "{";
    int c = (int)size();
    for (auto k : *this) {
      s += fmt::format("{}", k);
      if (--c > 0) {
	s += ",";
      }
    }
    s += "}";
    return s;
  }

  /** returns a bitset_set with the elements from lhs which are not found in rhs
   *
   * Useful to replace calls to std::difference which looked at the complete
   * sets.
   */
  // 取左侧独有成员，纠删码读取用目标分片减去已有分片。
  static bitset_set difference(const bitset_set &lhs, const bitset_set &rhs) {
    bitset_set res;
    // 逐字屏蔽右侧置位，两个输入集合保持不变。
    for (size_t i = 0; i < word_count; ++i) {
      res.words[i] = lhs.words[i] & ~rhs.words[i];
    }
    return res;
  }

  /** returns a bitset_set with the elements from lhs which are found in rhs
   *
   * Useful to replace calls to std::intersection which looked at the complete
   * sets.
   */
  // 仅保留两侧共同成员，可从缺失集合中分别选出数据片和校验片。
  static bitset_set intersection(const bitset_set &lhs, const bitset_set &rhs) {
    bitset_set res;
    // 对应字按位与，不依赖键的逐项比较。
    for (size_t i = 0; i < word_count; ++i) {
      res.words[i] = lhs.words[i] & rhs.words[i];
    }
    return res;
  }

  /** Spaceship operator! Woosh... */
  // 按存储字顺序比较数值，顺序与逐个枚举键比较可能不同。
  friend std::strong_ordering operator<=>(const bitset_set &lhs,
                                          const bitset_set &rhs) {
    // 从低编号字开始，首个不同字决定整个集合的次序。
    for (size_t i = 0; i < word_count; ++i) {
      if (lhs.words[i] != rhs.words[i]) {
        return lhs.words[i] <=> rhs.words[i];
      }
    }

    // 所有字相同才判定等价。
    return std::strong_ordering::equal;
  }

  /** Left shift operator - shifts all bits left by n positions.
   * Bits that shift beyond max_bits are lost.
   */
  // 将成员编号整体增大，超出固定容量的高位直接丢弃。
  friend bitset_set operator<<(const bitset_set &lhs, unsigned int n) {
    bitset_set result;
    // 零位移返回完整副本，也避免整字循环的无符号下标回绕。
    if (n == 0) {
      result.copy(lhs);
      return result;
    }
    // 位移覆盖整个容量时没有任何成员能保留。
    if (n >= max_bits) {
      // All bits shifted out
      return result;
    }

    // 分解为整字偏移和字内偏移，后者决定是否需要跨字拼接。
    unsigned int word_shift = n / bits_per_uint64_t;
    unsigned int bit_shift = n % bits_per_uint64_t;

    // 恰好整字移动时无需计算移位宽度为六十四的表达式。
    if (bit_shift == 0) {
      // Simple word-aligned shift
      // 从高到低复制可达的源字，低端空出的字保持零。
      for (size_t i = word_count - 1; i >= word_shift; --i) {
        result.words[i] = lhs.words[i - word_shift];
      }
    } else {
      // Shift with bit offset
      // 互补位移用于提取较低源字中移出的高位。
      unsigned int complement_shift = bits_per_uint64_t - bit_shift;
      // 每个目标字拼接当前源字左移结果与低一字的进位。
      for (size_t i = word_count - 1; i > word_shift; --i) {
        result.words[i] = (lhs.words[i - word_shift] << bit_shift) |
                          (lhs.words[i - word_shift - 1] >> complement_shift);
      }
      // 最低可达字没有更低来源，只保留首字左移的部分。
      result.words[word_shift] = lhs.words[0] << bit_shift;
    }

    return result;
  }

  /** Right shift operator - shifts all bits right by n positions.
   * Bits that shift below 0 are lost.
   */
  // 将成员编号整体减小，越过零的成员消失。
  friend bitset_set operator>>(const bitset_set &lhs, unsigned int n) {
    bitset_set result;
    // 零位移不改变成员，直接复制返回。
    if (n == 0) {
      result.copy(lhs);
      return result;
    }
    // 位移达到容量时结果为空集。
    if (n >= max_bits) {
      // All bits shifted out
      return result;
    }

    // 先计算跳过的源字数，再处理字内余量。
    unsigned int word_shift = n / bits_per_uint64_t;
    unsigned int bit_shift = n % bits_per_uint64_t;

    // 整字对齐时可直接复制，无需从高一字借位。
    if (bit_shift == 0) {
      // Simple word-aligned shift
      // 从低端依次填入仍有来源的字，高端空位保持零。
      for (size_t i = 0; i < word_count - word_shift; ++i) {
        result.words[i] = lhs.words[i + word_shift];
      }
    } else {
      // Shift with bit offset
      // 互补位移将高一源字的低位移到本字高端。
      unsigned int complement_shift = bits_per_uint64_t - bit_shift;
      // 逐字拼接右移结果和高一字补入的位。
      for (size_t i = 0; i < word_count - word_shift - 1; ++i) {
        result.words[i] = (lhs.words[i + word_shift] >> bit_shift) |
                          (lhs.words[i + word_shift + 1] << complement_shift);
      }
      // 最后一个有效目标字只有最高源字提供内容。
      result.words[word_count - word_shift - 1] =
        lhs.words[word_count - 1] >> bit_shift;
    }

    return result;
  }

  /** Left shift assignment operator */
  // 先按左移规则生成结果，再整体替换当前成员。
  bitset_set &operator<<=(unsigned int n) {
    *this = *this << n;
    return *this;
  }

  /** Right shift assignment operator */
  // 右移赋值沿用越过低端即丢弃的规则。
  bitset_set &operator>>=(unsigned int n) {
    *this = *this >> n;
    return *this;
  }

  /** Bitwise AND operator - returns intersection of two sets */
  // 生成独立交集，保留两个原集合。
  friend bitset_set operator&(const bitset_set &lhs, const bitset_set &rhs) {
    bitset_set result;
    // 每轮只把两侧共同置位的编号写入结果。
    for (size_t i = 0; i < word_count; ++i) {
      result.words[i] = lhs.words[i] & rhs.words[i];
    }
    return result;
  }

  /** Bitwise OR operator - returns union of two sets */
  // 生成独立并集，相同编号只出现一次。
  friend bitset_set operator|(const bitset_set &lhs, const bitset_set &rhs) {
    bitset_set result;
    // 任一来源置位就把该成员纳入结果。
    for (size_t i = 0; i < word_count; ++i) {
      result.words[i] = lhs.words[i] | rhs.words[i];
    }
    return result;
  }

  /** Bitwise AND assignment operator - sets this to intersection with other */
  // 用另一集合原地筛选当前成员。
  bitset_set &operator&=(const bitset_set &other) {
    // 逐字清除对方缺少的位，不引入新成员。
    for (size_t i = 0; i < word_count; ++i) {
      words[i] &= other.words[i];
    }
    return *this;
  }

  /** Bitwise OR assignment operator - sets this to union with other */
  // 原地并入另一集合，返回自身供连续更新。
  bitset_set &operator|=(const bitset_set &other) {
    // 逐字补入缺少的成员，已置位的编号保持不变。
    for (size_t i = 0; i < word_count; ++i) {
      words[i] |= other.words[i];
    }
    return *this;
  }
};

// make sure fmt::range would not try (and fail) to treat bitset_set as a range
template<size_t NumBitsV, typename KeyT>
struct fmt::is_range<bitset_set<NumBitsV, KeyT>, char> : std::false_type {};

