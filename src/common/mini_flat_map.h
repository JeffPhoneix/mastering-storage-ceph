// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <cstddef>
#include <fmt/ranges.h>
#include <memory>
#include <vector>

#include "common/bitset_set.h"
#include "common/fmt_common.h"
#include "include/ceph_assert.h"


// 用分片编号直接索引固定数量的槽，空槽不构造值，遍历只暴露已占用的槽。
/* This class struct provides an API similar to std::map, but with the
 * restriction that "Key" must cast to/from IntT without ambiguity. For
 * example, the key could be a simple wrapper for an int8_t, used to provide
 * some type safety.  Additionally, the constructor must be passed the max
 * value of the key, referred to as max_size.
 *
 * Signing:  This library allows for IntT to be signed OR unsigned. If a signed
 * type is used, then only POSITIVE values of KeyT are permitted in the map.
 *
 * The structure is a vector of optionals, indexed by the key. This therefore
 * provides O(1) lookup, with an extremely low constant overhead. The size
 * reflects the number of populated optionals, which is tracked independently.
 *
 * This was written generically, but with a single purpose in mind (in Erasure
 * Coding), so the interface is not as complete as it could be.
 */
template<typename KeyT, typename ValueT, typename IntT = int_fast8_t>
requires(ExplicitlyCastableToOrFrom<KeyT, IntT>)
class mini_flat_map {
  // 每个槽用可选值区分缺失和已构造的默认值。
  using vector_type = std::optional<ValueT>;
  // 键由遍历位置提供，值引用指向槽内对象。
  using value_type = std::pair<const KeyT &, ValueT &>;

  // 先按指定整数类型解释键，再转为无符号下标与容量比较。
  static unsigned int unsigned_cast(KeyT const k) {
    IntT i = static_cast<IntT>(k);
    return static_cast<unsigned int>(i);
  }

  // 内部访问要求键可表示为非负且小于槽数的下标。
  void range_check(KeyT const k) const {
    IntT i_s = static_cast<IntT>(k);
    unsigned int i_u = static_cast<unsigned int>(i_s);
    // 最大合法编号比容量小一，尾位置不能用来读写。
    ceph_assert(0 <= i_s && i_u < max_size());
  }

 public:
  // 同一套扫描逻辑按模板参数提供只读或可写的值引用。
  template<bool is_const>
  class _iterator {
    friend class mini_flat_map;

   public:
    // types required by std::iterator_traits
    // 两种游标都只读键，只有可写游标允许经引用改变值。
    using value_type = std::conditional_t<is_const,
                                          const std::pair<const KeyT &,
                                                          const ValueT &>,
                                          std::pair<const KeyT &, ValueT &>>;
    // 迭代距离沿用指针差值类型。
    using difference_type = std::ptrdiff_t;
    // 指针类型描述游标提供的键值对视图。
    using pointer = const value_type *;
    // 引用指向游标保存的键值对，并不拥有槽内值。
    using reference = const value_type &;
    // 对外按键递增提供前向遍历。
    using iterator_category = std::forward_iterator_tag;

   private:
   // 只读游标通过常量容器指针访问槽。
   using mini_flat_map_p = std::conditional_t<is_const,
                                              const mini_flat_map *,
                                              mini_flat_map *>;
    // 借用所属映射，判等还需核对是否来自同一容器。
    mini_flat_map_p map;
    // 缓存当前键和值的引用对，移动到下一项时重新绑定。
    std::optional<value_type> value;
    // 键保存在游标中，底层向量只按编号保存值。
    KeyT key;

    // 从当前编号向后跳过空槽，直到命中或到达容量边界。
    void progress() {
      // 先判断下标是否有效，短路避免对尾位置调用内部访问器。
      while (unsigned_cast(key) < map->data.size() && !map->_at(key)) {
        // 逐个增加候选编号，空槽不产生迭代结果。
        key = KeyT(static_cast<IntT>(key) + 1);
      }

      // 命中后重建引用对，尾位置只能比较、不能解引用。
      if (unsigned_cast(key) < map->data.size()) {
        value.emplace(key, *(map->_at(key)));
      }
    }

   public:
    // 从零号槽开始扫描，空映射会一直前进到尾位置。
    _iterator(mini_flat_map_p map) : map(map), key(0) {
      progress();
    }

    // 按已知位置构造，范围内的键必须已存在，构造过程不会跳过空槽。
    _iterator(mini_flat_map_p map, KeyT key) : map(map), key(key) {
      // 合法位置直接借用槽值，避免重新查找。
      if (unsigned_cast(key) < map->data.size()) {
        value.emplace(key, *map->_at(key));
      } else {
        // 非元素位置只允许恰好等于容量的尾标记。
        ceph_assert(unsigned_cast(key) == map->data.size());  // end
      }
    }

    // Only for end constructor.
    // 专用尾游标由槽数构造，不读取最后一个槽的内容。
    _iterator(mini_flat_map_p map, size_t map_size) : map(map), key(map_size) {
      ceph_assert(map_size == map->data.size());
    }

    // 先离开当前编号，再搜索下一个已占用的位置。
    _iterator &operator++() {
      key = KeyT(static_cast<IntT>(key) + 1);
      progress();
      return *this;
    }

    // 后置递增先复制游标，副本中的引用对仍引用原来的对象。
    _iterator operator++(int) {
      _iterator tmp(*this);
      this->operator++();
      return tmp;
    }

    // 位置和所属容器均相同才表示同一游标。
    bool operator==(const _iterator &other) const {
      return key == other.key && map == other.map;
    }

    // 借用当前引用对，推进游标之后应重新取得视图。
    value_type &operator*() {
      return *value;
    }

    // 提供成员访问，调用方需先排除尾游标。
    value_type *operator->() {
      return value.operator->();
    }

    // 赋值只迁移键，所属映射不变，适用于同一映射内重新定位。
    _iterator &operator=(const _iterator &other) {
      // 排除自赋值后在当前容器重新查找并绑定值。
      if (this != &other) {
        key = other.key;
        progress();  // populate value
      }
      return *this;
    }
  };

  // 可写游标用于原地修改或删除分片值。
  using iterator = _iterator<false>;
  // 只读游标不会借出可修改的值引用。
  using const_iterator = _iterator<true>;

  static_assert(std::input_or_output_iterator<iterator>);
  static_assert(std::input_or_output_iterator<const_iterator>);

 private:
  // 向量长度决定可用编号范围，空洞仍占据槽位。
  std::vector<vector_type> data;
  // 缓存可写遍历的尾位置，其键在构造时固定。
  const iterator _end;
  // 只读遍历另存一个绑定本对象的尾游标。
  const const_iterator _const_end;
  // 单独累计有值的槽数，使判空无需遍历向量。
  size_t _size;

  // 返回可写槽本身，允许在未占用的位置原地构造。
  std::optional<ValueT> &_at(const KeyT &k) {
    // 先断言键在范围内，随后按下标访问无需额外查找。
    range_check(k);
    return data[static_cast<IntT>(k)];
  }

  // 只读访问可区分空槽与已构造的值。
  const std::optional<ValueT> &_at(const KeyT &k) const {
    // 读取槽状态前也要求编号合法。
    range_check(k);
    return data[static_cast<IntT>(k)];
  }

 public:
  // 按最大槽数一次分配，初始所有槽为空，尾标记取容量而非元素数。
  /** Basic constructor. The mini_flat_map cannot be re-sized, so there is no
   * default constructor.
   */
  mini_flat_map(size_t max_size)
    : data(max_size),
      _end(this, max_size),
      _const_end(this, max_size),
      _size(0) {
  }

  // 接管源向量并为新对象重新绑定尾游标，源计数没有显式清零。
  /** Move constructor, forwards the move to the vector
   * This has O(N) complexity.
   */
  mini_flat_map(mini_flat_map &&other) noexcept
    : data(std::move(other.data)),
      _end(this, data.size()),
      _const_end(this, data.size()),
      _size(other.size()) {}

  // 先建立固定容量，再从输入键值范围加载已占用的槽。
  /** Generic initializer iterator constructor, similar to std::map constructor
   * of the same name.
   */
  template<class InputIt>
  mini_flat_map(size_t max_size, const InputIt first, const InputIt last)
    : mini_flat_map(max_size) {
    // 逐项转换键并插入，重复键沿用第一次成功插入的值。
    for (InputIt it = first; it != last; ++it) {
      const KeyT k(it->first);
      auto &args = it->second;
      emplace(k, args);
    }
  }

  // 复制时按源容量建表，遍历只传递非空槽。
  /** Copy constructor. Forwards the copy onto the vector */
  mini_flat_map(const mini_flat_map &other) noexcept
    : mini_flat_map(other.data.size(), other.begin(), other.end()) {
    // 核对有效项数量，防止复制时丢失分片。
    ceph_assert(_size == other._size);
  }

  // 将传统映射按显式容量转成直接寻址的槽数组。
  /** Map compatibility. Some legacy code required conversion from std::map.
   * This is similar to the move constructor
   */
  mini_flat_map(size_t max_size, const std::map<KeyT, ValueT> &&other) : data(
    max_size), _end(this, max_size), _const_end(this, max_size), _size(0) {
    // 源映射带常量限定，转成右值也不保证能移走值资源。
    for (auto &&[k, t] : other) {
      emplace(k, std::move(t));
    }
    // 目标有效项数应与源键数一致。
    ceph_assert(_size == other.size());
  }

  // 普通整数键通过范围构造转为分片键。
  /** Map compatibility. Some legacy code required conversion from std::map.
   * This is similar to the copy constructor
   */
  mini_flat_map(size_t max_size, const std::map<int, ValueT> &other)
    : mini_flat_map(max_size, other.begin(), other.end()) {
    // 检查转换后没有因键冲突减少条目。
    ceph_assert(_size == other.size());
  }

  // 先检查编号再检查槽是否有值，越界查询直接返回假。
  /** Checks if there is an element with key equivalent to key in the container.
   * @param key that may be contained
   */
  bool contains(const KeyT &key) const {
    return unsigned_cast(key) < data.size() && data.at(unsigned_cast(key));
  }

  // 依据已占用槽数判空，预分配容量不计入元素数。
  /** Checks if the container has no elements. */
  [[nodiscard]] bool empty() const noexcept {
    return _size == 0;
  }

  // 交换向量和计数时不交换尾标记，双方需有相同容量才能保持遍历边界。
  /** Exchanges the contents of the container with those of other. Does not
   * invoke any move, copy, or swap operations on individual elements.
   *
   * @param other - map to be modified
   */
  void swap(mini_flat_map &other) noexcept {
    data.swap(other.data);
    std::swap(_size, other._size);
  }

  // 销毁所有已构造的值并保留可复用的槽数组。
  /** Erases all elements from the container. */
  void clear() {
    // 已空时不用扫描整个容量。
    if (!_size) {
      return;
    }
    // 逐槽重置可选值，释放各分片值持有的资源。
    for (auto &&d : data) {
      d.reset();
    }
    // 全部槽处理完才将有效项数归零。
    _size = 0;
  }

  // 移动赋值接管向量和计数，目标尾标记不会随新容量更新。
  /** Assignment with move operator */
  mini_flat_map &operator=(mini_flat_map &&other) noexcept {
    data = std::move(other.data);
    _size = other._size;
    return *this;
  }

  // 复制赋值先清空再重建，源与目标是同一对象时原内容也会被清掉。
  /** Assignment with copy operator */
  mini_flat_map &operator=(const mini_flat_map &other) {
    // 保持容量一致，确保既有尾游标仍对应正确边界。
    ceph_assert(data.size() == other.data.size());
    clear();

    // 只为源中存在的键构造独立值副本。
    for (auto &&[k, v] : other) {
      emplace(k, ValueT(v));
    }

    // 填充完毕后核对有效项数。
    ceph_assert(_size == other._size);

    return *this;
  }

  // 按可写游标删除并将传入游标推进到下一项。
  /** Removes specified element from the container.
   * @param i - iterator to remove
   * @return iterator - pointing at next element (or end)
   */
  iterator erase(iterator &i) {
    // 先释放槽内值，再从刚清空的位置跳过连续空槽。
    erase(i->first);
    i.progress();
    return i;
  }

  // 只读游标也可用来指定删除位置，返回值改为可写游标。
  /** Removes specified element from the container.
   * NOTE: returns iterator, rather than const_iterator as per std::map::erase
   * @param i - const_iterator to remove
   * @return iterator - pointing at next element (or end)
   */
  iterator erase(const_iterator &i) {
    // 删除后重新定位原游标，用其新键构造返回位置。
    erase(i->first);
    i.progress();
    return iterator(this, i.key);
  }

  // 按键删除并报告实际释放的槽数。
  /** Removes specified element from the container.
   * @param k - key to remove
   * @return size_t - 1 if element removed, 0 otherwise.
   */
  size_t erase(const KeyT &k) {
    // 越界或空槽都不扣减有效计数。
    if (!contains(k)) {
      return 0;
    }
    // 对已存在的键只扣一次计数，重置时结束值的生命周期。
    _size--;
    data.at(IntT(k)).reset();
    return 1;
  }

  // 常量映射从首个已占用槽开始遍历。
  /** @return begin const_iterator */
  const_iterator begin() const {
    return cbegin();
  }

  // 常量映射使用只读尾标记判断结束。
  /** @return end const_iterator */
  const_iterator end() const {
    return cend();
  }

  // 显式构造只读首游标，跳过前导空槽。
  /** @return begin const_iterator */
  const_iterator cbegin() const {
    return const_iterator(this);
  }

  // 返回构造时保存的只读尾位置。
  /** @return end const_iterator */
  const_iterator cend() const {
    return _const_end;
  }

  // 扫描到首个可写值，空表直接到尾。
  /** @return begin iterator */
  iterator begin() {
    return iterator(this);
  }

  // 取回与当前容器绑定的可写尾标记。
  /** @return end iterator */
  iterator end() {
    return _end;
  }

  // 返回实际存在的键数，空洞不参与统计。
  /** return number of elements in map, This is the number of optionals
   * which are not null in the map.
   * @return size_t size
   */
  size_t size() const {
    return _size;
  }

  // 返回槽总数，也是合法键区间的排他上界。
  /** return maximum number of elements that container can hold.
   * @return size_t
   */
  auto max_size() const {
    return data.size();
  }

  // 要求键已存在，借出值的可写引用而不隐式插入。
  /** Returns a reference to the mapped value of the element with specified key.
   * If no such element exists, an exception of type std::out_of_range is
   * thrown.
   *
   * @param k - key
   * @return reference to value.
   */
  ValueT &at(const KeyT &k) {
    // 越界和空槽都以找不到键的异常报告。
    if (!contains(k)) {
      throw std::out_of_range("Key not found");
    }
    return *data.at(IntT(k));
  }

  // 只读访问同样要求槽已占用，返回引用依赖该值继续存活。
  /** Returns a reference to the mapped value of the element with specified key.
   * If no such element exists, an exception of type std::out_of_range is
   * thrown.
   *
   * @param k - const key
   * @return const reference to value.
   */
  const ValueT &at(const KeyT &k) const {
    // 缺失时抛出异常，调用者可先用存在性查询探测。
    if (!contains(k)) {
      throw std::out_of_range("Key not found");
    }
    return *data.at(IntT(k));
  }

  // 依键值内容判等，允许两侧预分配容量不同。
  /** Equality operator */
  bool operator==(mini_flat_map const &other) const {
    // 有效项数不同即可排除相等。
    if (_size != other._size) {
      return false;
    }

    // 数量相同后只需遍历一侧，逐键核对存在性和值。
    for (auto &&[k, v] : *this) {
      // 对方缺键就直接返回，避免对空槽调用取值接口。
      if (!other.contains(k)) {
        return false;
      }
      // 同键但对应分片内容不同也不能判为相等。
      if (other.at(k) != v) {
        return false;
      }
    }

    return true;
  }

  // 仅对未占用的合法槽原地构造，重复插入保留旧值。
  /** Inserts a new element into the container constructed in-place with the
   * given args, if there is no element with the key in the container.
   *
   * The constructor of the new element is called with exactly the same
   * arguments as supplied to emplace, forwarded via
   * std::forward<Args>(args).... The element may be constructed even if there
   * already is an element with the key in the container, in which case the
   * newly constructed element will be destroyed immediately (see try_emplace()
   * if this behavior is undesirable).
   *
   * This is different to the std::map interface, in that key must be
   * provided explicitly, rather than constructed. THis does provide some
   * performance gains and should have the same behaviour.
   *
   * Careful use of emplace allows the new element to be constructed while
   * avoiding unnecessary copy or move operations.
   *
   * This also differs to std::map in that no iterators are returned
   *
   * @param k - key to add
   * @param args to construct value.
   *
   * @return true if inserted.
   */
  template<class... Args>
  bool emplace(const KeyT &k, Args &&... args) {
    // 未命中才转发构造参数，越界键仍会触发内部范围断言。
    if (!contains(k)) {
      // 计数先于值构造增加，此处没有对构造异常回滚计数。
      _size++;
      _at(k).emplace(std::forward<Args>(args)...);
      return true;
    }
    // 已有值时返回假，不替换槽内容。
    return false;
  }

  // 按常量引用复制插入，复用已有键拒绝覆盖的规则。
  /** Inserts an element into the container using the copy operator */
  bool insert(const KeyT &k, const ValueT &value) {
    return emplace(k, value);
  }

  // 下标读取也可能改变映射，缺键时需能默认构造值。
  /** Returns a reference to the value that is mapped to a key equivalent to
   * key, performing an insertion if such key does not already exist.
   *
   * Since the key is not stored explicitly, there is no "move" variant as
   * there is in std::map.
   */
  ValueT &operator[](const KeyT &s) {
    // 先判断是否已占用，避免覆盖已有分片。
    if (!contains(s)) {
      // 在合法空槽中构造默认值并检查插入成功。
      ceph_assert(emplace(s));
    }
    // 新旧两种路径都返回槽内对象的可写引用。
    return at(s);
  }

  // 直接寻址保证每个编号最多对应一个值。
  /** Returns the number of elements with key that compares equivalent to the
   * specified argument. Each key can only exist once, so cannot return more
   * than 1.
   */
  size_t count(const KeyT &key) const {
    return contains(key) ? 1 : 0;
  }

  // 精确查找可写项，缺键不会像遍历那样跳向下一项。
  /** Returns an iterator to the specified key or end if it does not exist.
   * O(1) search with low overahead.
   * @param key
   * * @return iterator.
   */
  iterator find(const KeyT &key) {
    // 空槽和越界键都返回缓存的尾游标。
    if (!contains(key)) {
      return _end;
    }
    // 只有确认槽非空后才直接构造引用对。
    return iterator(this, key);
  }

  // 只读查找按相同规则返回命中项或只读尾标记。
  /** Returns a const_iterator to the specified key or end if it does not exist.
   * O(1) search with low overahead.
   * @param key
   * @return const_iterator.
   */
  const_iterator find(const KeyT &key) const {
    // 未命中时不解引用空槽。
    if (!contains(key)) {
      return _const_end;
    }
    return const_iterator(this, key);
  }

  // 将有值的键并入目标位图，纠删码路径据此统计已有分片。
  template<size_t N>
  void populate_bitset_set(bitset_set<N, KeyT> &set) const {
    // 按编号遍历全部槽，目标位图须能容纳所有已使用的键。
    for (IntT ki = 0; static_cast<unsigned>(ki) < data.size(); ++ki) {
      KeyT k(ki);
      // 只有已构造值的槽才置位，空槽不会清除目标原有成员。
      if (_at(k)) {
        set.insert(k);
      }
    }
  }

  /** Standard ostream operator */
  friend std::ostream &operator<<(std::ostream &lhs,
                                  const mini_flat_map<KeyT, ValueT> &rhs) {
    unsigned int c = 0;
    lhs << "{";
    for (auto &&[k, v] : rhs) {
      lhs << k << ":" << v;
      c++;
      if (c < rhs._size) {
        lhs << ",";
      }
    }
    lhs << "}";
    return lhs;
  }

  std::string fmt_print() const
  requires fmt::formattable<KeyT> && fmt::formattable<ValueT> {
    int c = (int)_size;
    std::string s = "{";
    for (auto&& [k, v] : *this) {
      s += fmt::format("{}:{}", k, v);
      if (--c > 0) {
	s += ",";
      }
    }
    s += "}";
    return s;
  }
};

// make sure fmt::range does not apply to mini_flat_map
template<typename KeyT, typename ValueT>
struct fmt::is_range<mini_flat_map<KeyT, ValueT>, char> : std::false_type {};

