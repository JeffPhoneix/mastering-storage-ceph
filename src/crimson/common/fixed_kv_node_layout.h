// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <algorithm>
#include <iostream>

#include <boost/iterator/counting_iterator.hpp>

#include "include/byteorder.h"
#include "include/crc32c.h"

#include "crimson/common/layout.h"

namespace crimson::common {

// 由迭代器的只读标记统一选择节点指针和底层字节指针的权限。
template <typename T, bool is_const>
struct maybe_const_t {
};
// 只读迭代器不能通过取得的指针覆盖节点内容。
template<typename T>
struct maybe_const_t<T, true> {
  using type = const T*;
};
// 可写迭代器允许节点内部直接搬移对应字节。
template<typename T>
struct maybe_const_t<T, false> {
  using type = T*;
};


/**
 * FixedKVNodeLayout
 *
 * Reusable implementation of a fixed size block mapping
 * K -> V with internal representations KINT and VINT.
 *
 * Uses absl::container_internal::Layout for the actual memory layout.
 *
 * The primary interface exposed is centered on the iterator
 * and related methods.
 *
 * Also included are helpers for doing splits and merges as for a btree.
 */
// 在外部提供的定长块中按相同下标配对键和值，逻辑类型与块内表示分别转换。
template <
  size_t CAPACITY,
  typename Meta,
  typename MetaInt,
  typename K,
  typename KINT,
  typename V,
  typename VINT,
  bool VALIDATE_INVARIANTS=true>
class FixedKVNodeLayout {
  // 借用上层节点的缓冲区，绑定前不能读取头部或解引用迭代器。
  char *buf = nullptr;

  // 五段依次存放校验值、有效条目数、元数据、键数组和值数组。
  using L = absl::container_internal::Layout<
    ceph_le32, ceph_le32, MetaInt, KINT, VINT>;
  // 两个数组均按最大条目数预留，增删不会改变值数组起点。
  static constexpr L layout{1, 1, 1, CAPACITY, CAPACITY};

public:
  // LBA 等节点据此静态检查容量是否恰好最大，按字段大小求和时未另计段间填充。
  static constexpr bool check_capacity(size_t node_size) {
    // 每多容纳一条记录就要同时增加一个内部键和一个内部值的空间。
    auto kv_size = sizeof(KINT) + sizeof(VINT);
    // layout_size should be consistent with the definition of layout
    auto layout_size =
	sizeof(ceph_le32)     // checksum
	+ sizeof(ceph_le32)   // size
	+ sizeof(MetaInt)     // meta
	+ kv_size * CAPACITY;  // keys and values
    // 当前容量须能放入指定字节数，剩余空间还须不足以再放一对。
    return layout_size <= node_size &&
	(layout_size + kv_size) > node_size;
  }

  // 迭代器以所属节点和槽号定位记录，插删后相同槽号可能对应另一个键。
  template <bool is_const>
  struct iter_t {
    friend class FixedKVNodeLayout;
    // 只读属性约束所指节点，迭代器自身仍能前进。
    using parent_t = typename maybe_const_t<FixedKVNodeLayout, is_const>::type;

    // 借用节点，复制迭代器不会延长节点寿命。
    parent_t node;
    // 槽号按条目计，等于有效条目数时表示尾后位置。
    uint16_t offset = 0;

    // 默认构造后需先绑定有效位置才能访问内容。
    iter_t() = default;
    // 调用者提供节点与槽号，构造时不检查是否可解引用。
    iter_t(
      parent_t parent,
      uint16_t offset) : node(parent), offset(offset) {}

    // 复制或移动只传递位置，不复制块内数据。
    iter_t(const iter_t &) noexcept = default;
    iter_t(iter_t &&) noexcept = default;
    // 允许可写位置转为只读位置，反向转换会绕开写权限限制。
    template<bool is_const_ = is_const>
    iter_t(const iter_t<false>& it, std::enable_if_t<is_const_, int> = 0)
      : iter_t{it.node, it.offset}
    {}
    // 赋值同时替换归属和槽号，避免沿用原节点。
    iter_t &operator=(const iter_t &) = default;
    iter_t &operator=(iter_t &&) = default;

    // Work nicely with for loops without requiring a nested type.
    // 范围遍历直接借用迭代器作为键值访问入口。
    using reference = iter_t&;
    // 解引用返回当前位置本身，键和值按需读取。
    iter_t &operator*() { return *this; }
    // 箭头运算让调用方直接使用位置上的访问方法。
    iter_t *operator->() { return this; }

    // 后置前进保留旧槽号供本次表达式使用。
    iter_t operator++(int) {
      auto ret = *this;
      ++offset;
      return ret;
    }

    // 前置前进返回新位置，由遍历方判断是否已到末尾。
    iter_t &operator++() {
      ++offset;
      return *this;
    }

    // 后置回退先排除首槽下溢，再返回移动前的位置。
    iter_t operator--(int) {
      assert(offset > 0);
      auto ret = *this;
      --offset;
      return ret;
    }

    // 前置回退不能越过零号槽，非空节点可从尾后退到末项。
    iter_t &operator--() {
      assert(offset > 0);
      --offset;
      return *this;
    }

    // 只在同一节点内计算无符号条目距离，调用者须保证左侧不早于右侧。
    uint16_t operator-(const iter_t &rhs) const {
      assert(rhs.node == node);
      return offset - rhs.offset;
    }

    // 按条目向后偏移，构造新位置时不改变当前迭代器。
    iter_t operator+(uint16_t off) const {
      return iter_t(
	node,
	offset + off);
    }
    // 向前偏移前须由调用方保证剩余槽号足够。
    iter_t operator-(uint16_t off) const {
      return iter_t(
	node,
	offset - off);
    }

    // 先核对节点归属，再按槽号判断是否为同一位置。
    friend bool operator==(const iter_t &lhs, const iter_t &rhs) {
      assert(lhs.node == rhs.node);
      return lhs.offset == rhs.offset;
    }

    // 不等比较沿用相等比较的同节点约束。
    friend bool operator!=(const iter_t &lhs, const iter_t &rhs) {
      return !(lhs == rhs);
    }

    // 混合比较只读和可写位置时也必须属于同一节点。
    friend bool operator==(const iter_t<is_const> &lhs, const iter_t<!is_const> &rhs) {
      assert(lhs.node == rhs.node);
      return lhs.offset == rhs.offset;
    }
    // 允许可写游标直接与只读边界进行终止判断。
    friend bool operator!=(const iter_t<is_const> &lhs, const iter_t<!is_const> &rhs) {
      return !(lhs == rhs);
    }
    // 从键数组对应槽位解码逻辑键。
    K get_key() const {
      return K(node->get_key_ptr()[offset]);
    }

    // 用后继键作为当前区间的排他上界。
    K get_next_key_or_max() const {
      auto next = *this + 1;
      // 末项没有后继，改用键类型最大值作为哨兵。
      if (next == node->end())
	return std::numeric_limits<K>::max();
      else
	return next->get_key();
    }

    // 在原槽写入内部表示，不经过增量记录器。
    void set_val(V val) const {
      // 即使迭代器对象本身为常量，写入权限仍由模板标记决定。
      static_assert(!is_const);
      node->get_val_ptr()[offset] = VINT(val);
    }

    // 将同下标的块内值还原为调用者使用的类型。
    V get_val() const {
      return V(node->get_val_ptr()[offset]);
    };

    // 区间左闭右开，末项也不包含最大值哨兵。
    bool contains(K addr) const {
      return (get_key() <= addr) && (get_next_key_or_max() > addr);
    }

    // 返回可在同一布局副本上重新定位的条目下标。
    uint16_t get_offset() const {
      return offset;
    }

  private:
    // 只允许节点内部改键，以便把顺序检查集中在插入和替换处。
    void set_key(K _lb) const {
      static_assert(!is_const);
      // 先按内部类型的赋值规则编码，再写入键槽。
      KINT lb;
      lb = _lb;
      node->get_key_ptr()[offset] = lb;
    }

    // 先按键元素定位再转为字节指针，供区间复制计算长度。
    typename maybe_const_t<char, is_const>::type get_key_ptr() const {
      return reinterpret_cast<
	typename maybe_const_t<char, is_const>::type>(
	  node->get_key_ptr() + offset);
    }

    // 值槽与键槽共用下标，字节步长由值的内部类型决定。
    typename maybe_const_t<char, is_const>::type get_val_ptr() const {
      return reinterpret_cast<
	typename maybe_const_t<char, is_const>::type>(
	  node->get_val_ptr() + offset);
    }
  };
  // 查找接口可用只读位置标识修改点。
  using const_iterator = iter_t<true>;
  // 节点内部用可写位置搬移和覆盖记录。
  using iterator = iter_t<false>;

  // 增量按键标识操作，重放时重新定位以适应此前增删造成的位移。
  struct delta_t {
    // 单字节操作码决定重放时是否需要已有键。
    enum class op_t : uint8_t {
      INSERT,
      REMOVE,
      UPDATE,
    } op;
    // 保留块内键表示，避免记录会随插删变化的槽号。
    KINT key;
    // 插入和更新携带新值，删除仅保留占位。
    VINT val;

    // 在已包含此前修改的节点上直接执行一条增量，避免再次记录。
    void replay(FixedKVNodeLayout &l) {
      switch (op) {
      // 插入按当前顺序寻找首个不小于目标键的位置。
      case op_t::INSERT: {
	l.insert(l.lower_bound(key), key, val);
	break;
      }
      // 删除依赖旧键存在，缺失说明当前节点与操作序列不符。
      case op_t::REMOVE: {
	auto iter = l.find(key);
	assert(iter != l.end());
	// 移走匹配项并收紧有效区间。
	l.remove(iter);
	break;
      }
      // 更新只覆盖已有键的值，查找失败不能退化成插入。
      case op_t::UPDATE: {
	auto iter = l.find(key);
	assert(iter != l.end());
	l.update(iter, val);
	break;
      }
      // 未定义操作码触发断言，此处没有跳过损坏记录的恢复流程。
      default:
	assert(0 == "Impossible");
      }
    }

    // 比较完整增量时连删除操作的占位值也参与。
    bool operator==(const delta_t &rhs) const {
      return op == rhs.op &&
	key == rhs.key &&
	val == rhs.val;
    }
  };

public:
  // 收集单个节点的有序修改，交由上层提取或重放。
  class delta_buffer_t {
    // 按调用顺序保存定长记录，同一键的多次修改不会自动合并。
    std::vector<delta_t> buffer;
  public:
    // 供上层判断是否有需要重放的修改。
    bool empty() const {
      return buffer.empty();
    }
    // 将新键值对转换成块内表示后追加插入记录。
    void insert(
      const K &key,
      const V &val) {
      KINT k;
      k = key;
      // 保存键和值的副本，后续移位不会改变记录内容。
      buffer.push_back(
	delta_t{
	  delta_t::op_t::INSERT,
	  k,
	  VINT(val)
	});
    }
    // 用现有键标识待覆盖的值槽。
    void update(
      const K &key,
      const V &val) {
      KINT k;
      k = key;
      // 只保存更新后的值，恢复依赖重放前的节点内容。
      buffer.push_back(
	delta_t{
	  delta_t::op_t::UPDATE,
	  k,
	  VINT(val)
	});
    }
    // 删除时先保留即将消失的键。
    void remove(const K &key) {
      KINT k;
      k = key;
      // 删除也按统一记录宽度写入，值字段默认构造。
      buffer.push_back(
	delta_t{
	  delta_t::op_t::REMOVE,
	  k,
	  VINT()
	});
    }
    // 按原始顺序应用全部记录，结束后仍保留缓冲内容。
    void replay(FixedKVNodeLayout &node) {
      // 前一条插入可能为后一条更新提供目标键。
      for (auto &i: buffer) {
	i.replay(node);
      }
    }
    // 输出长度按整个记录对象的字节宽度计算，包含可能的填充。
    size_t get_bytes() const {
      return buffer.size() * sizeof(delta_t);
    }
    // 向上层提供连续的增量字节副本，原记录仍由本对象持有。
    void copy_out(char *out, size_t len) {
      // 要求目标长度与整批记录相等，避免截断。
      assert(len == get_bytes());
      ::memcpy(out, reinterpret_cast<const void *>(buffer.data()), get_bytes());
    }
    // 从兼容内部表示的连续字节区恢复记录序列。
    void copy_in(const char *out, size_t len) {
      // 只允许装入空缓冲，避免覆盖尚未消费的增量。
      assert(empty());
      // 输入必须恰好由完整记录组成。
      assert(len % sizeof(delta_t) == 0);
      // 以字节终点确定尾后位置，复制后不再依赖输入缓冲区。
      buffer = std::vector(
	reinterpret_cast<const delta_t*>(out),
	reinterpret_cast<const delta_t*>(out + len));
    }
    // 记录内容和顺序均相同才视为同一批增量。
    bool operator==(const delta_buffer_t &rhs) const {
      return buffer == rhs.buffer;
    }
    // 清空待处理记录，不撤销已作用于节点的修改。
    void clear() {
      buffer.clear();
    }
    // 让调用方按顺序直接访问每条可修改的记录。
    template <typename Func>
    void for_each(Func &&f) {
      for (auto &i : buffer) {
        // 传递记录引用，回调的修改会保留在原缓冲中。
        std::invoke(std::forward<Func>(f), i);
      }
    }
  };

  // 按给定槽号插入，是否另存增量由上层节点状态决定。
  void journal_insert(
    const_iterator _iter,
    const K &key,
    const V &val,
    delta_buffer_t *recorder) {
    // 在当前可写节点重建位置，要求与传入位置的槽位布局一致。
    auto iter = iterator(this, _iter.offset);
    // 固定内部节点仅在已有块待修改时提供记录器，新块可直接写入完整内容。
    if (recorder) {
      recorder->insert(
	key,
	val);
    }
    // 记录完成后立即修改内存中的键值数组，此处没有提交磁盘写入。
    insert(iter, key, val);
  }

  // 用槽位原有的键记录更新，调用方只需提供新值。
  void journal_update(
    const_iterator _iter,
    const V &val,
    delta_buffer_t *recorder) {
    // 从当前节点读取目标位置，避免通过只读迭代器写入。
    auto iter = iterator(this, _iter.offset);
    // 存在记录器时按键保存新值，重放不依赖当前槽号。
    if (recorder) {
      recorder->update(iter->get_key(), val);
    }
    // 即使没有记录器也要使当前节点读到新值。
    update(iter, val);
  }

  // 替换同时改变键和值，增量中用删除再插入表达。
  void journal_replace(
    const_iterator _iter,
    const K &key,
    const V &val,
    delta_buffer_t *recorder) {
    // 将原槽号映射到待修改的节点。
    auto iter = iterator(this, _iter.offset);
    // 只有需要增量时才拆成两条记录。
    if (recorder) {
      // 在旧键被覆盖前记下删除目标。
      recorder->remove(iter->get_key());
      // 随后追加新键值，重放时会重新查找插入位置。
      recorder->insert(key, val);
    }
    // 内存中直接覆盖原槽，因此新键必须仍处于相邻键之间。
    replace(iter, key, val);
  }


  // 删除前按槽位取得旧键，移位后该槽可能已属于后继。
  void journal_remove(
    const_iterator _iter,
    delta_buffer_t *recorder) {
    // 在本节点重建可写位置以便压紧数组。
    auto iter = iterator(this, _iter.offset);
    // 有记录器时保留旧键，删除记录不需要旧值。
    if (recorder) {
      recorder->remove(iter->get_key());
    }
    // 移动后继并缩短有效范围。
    remove(iter);
  }


  // 空构造只建立布局对象，缓冲区由上层取得后另行绑定。
  FixedKVNodeLayout() : buf(nullptr) {}

  // 通过基类析构派生节点时不在此释放借用的字节区。
  virtual ~FixedKVNodeLayout() = default;

  // 绑定或重绑节点存储，大小、对齐和有效期由提供者保证。
  void set_layout_buf(char *_buf) {
    // 拒绝空地址，后续字段访问都以它为基准。
    assert(_buf != nullptr);
    buf = _buf;
  }

  // 只读遍历从零号槽开始，空节点此处也等于尾后位置。
  const_iterator begin() const {
    return const_iterator(
      this,
      0);
  }

  // 只读边界取当前有效数，预留的空槽不参与遍历。
  const_iterator end() const {
    return const_iterator(
      this,
      get_size());
  }

  // 可写起点也可作为向空节点复制记录的目标。
  iterator begin() {
    return iterator(
      this,
      0);
  }

  // 用当前长度构造追加位置，长度变更后应重新取得。
  iterator end() {
    return iterator(
      this,
      get_size());
  }

  // 按指定槽号定位，只读调用方负责检查边界。
  const_iterator iter_idx(uint16_t off) const {
    return const_iterator(
      this,
      off);
  }

  // 逐项检查精确匹配，找不到时返回尾后位置。
  const_iterator find(K l) const {
    auto ret = begin();
    // 只扫描有效区间，首个相等键即结束查找。
    for (; ret != end(); ++ret) {
      if (ret->get_key() == l)
	break;
    }
    return ret;
  }
  // 复用只读查找，在同一节点恢复可写位置。
  iterator find(K l) {
    const auto &tref = *this;
    return iterator(this, tref.find(l).offset);
  }

  // 在有序槽号区间二分查找首个大于等于目标的键。
  const_iterator lower_bound(K l) const {
    auto it = std::lower_bound(boost::make_counting_iterator<uint16_t>(0),
	                       boost::make_counting_iterator<uint16_t>(get_size()),
		               l,
		               // 比较时才解码候选键，无需复制整个键数组。
		               [this](uint16_t i, K key) {
			         const_iterator iter(this, i);
			         return iter->get_key() < key;
			       });
    // 若全部键都更小，计数迭代器的结果就是有效条目数。
    return const_iterator(this, *it);
  }

  // 将下界槽号转为可写位置，供插入使用。
  iterator lower_bound(K l) {
    const auto &tref = *this;
    return iterator(this, tref.lower_bound(l).offset);
  }

  // 查找首个严格大于目标的键，相等项被划入左侧。
  const_iterator upper_bound(K l) const {
    auto it = std::upper_bound(boost::make_counting_iterator<uint16_t>(0),
	                       boost::make_counting_iterator<uint16_t>(get_size()),
		               l,
		               // 上界比较以查询键为左操作数，与下界的比较方向相反。
		               [this](K key, uint16_t i) {
			         const_iterator iter(this, i);
			         return key < iter->get_key();
			       });
    // 无更大键时仍以尾后槽号表示结果。
    return const_iterator(this, *it);
  }

  // 保留上界位置同时允许调用方修改对应槽。
  iterator upper_bound(K l) {
    const auto &tref = *this;
    return iterator(this, tref.upper_bound(l).offset);
  }

  // 取有效数的一半向下取整，奇数时右侧多一项。
  const_iterator get_split_pivot() const {
    return iter_idx(get_size() / 2);
  }

  // 头部第二段保存小端计数，迭代器接口按十六位条目数读取。
  uint16_t get_size() const {
    return *layout.template Pointer<1>(buf);
  }

  /**
   * set_size
   *
   * Set size representation to match size
   */
  // 写回有效条目数，调用者负责同步搬移键和值。
  void set_size(uint16_t size) {
    *layout.template Pointer<1>(buf) = size;
  }

  // 第一段保存已经写入节点的校验值，读取不会重算。
  uint32_t get_phy_checksum() const {
    return *layout.template Pointer<0>(buf);
  }

  // 单独回填校验字段，不改动键值区。
  void set_phy_checksum(uint32_t checksum) {
    *layout.template Pointer<0>(buf) = checksum;
  }

  // 以一为初值，从值数组逆序累计到条目数字段。
  uint32_t calc_phy_checksum() const {
    return calc_phy_checksum_iteratively<4>(1);
  }

  /**
   * get_meta/set_meta
   *
   * Enables stashing a templated type within the layout.
   * Cannot be modified after initial write as it is not represented
   * in delta_t
   */
  // 从第三段解码节点范围等元数据。
  Meta get_meta() const {
    MetaInt &metaint = *layout.template Pointer<2>(buf);
    return Meta(metaint);
  }
  // 用内部表示初始化元数据，普通增量没有对应的修改操作。
  void set_meta(const Meta &meta) {
    *layout.template Pointer<2>(buf) = MetaInt(meta);
  }

  // 返回编译期预留的槽数，供上层判断是否需要分裂。
  constexpr static size_t get_capacity() {
    return CAPACITY;
  }

  // 只比较有效键值序列，元数据、校验值和闲置槽不参与。
  bool operator==(const FixedKVNodeLayout &rhs) const {
    // 长度不同即可判定序列不同。
    if (get_size() != rhs.get_size()) {
      return false;
    }

    auto iter = begin();
    auto iter2 = rhs.begin();
    // 两个节点同步推进，任何一对键或值不同都提前退出。
    while (iter != end()) {
      if (iter->get_key() != iter2->get_key() ||
	  iter->get_val() != iter2->get_val()) {
	return false;
      }
      iter++;
      iter2++;
    }
    return true;
  }

  /**
   * split_into
   *
   * Takes *this and splits its contents into left and right.
   */
  // 将源节点分入两个目标节点，以右节点首键作为分界。
  K split_into(
    FixedKVNodeLayout &left,
    FixedKVNodeLayout &right) const {
    // 分界位置必须可解引用，调用方应提供非空源节点。
    auto piviter = get_split_pivot();

    // 左侧只复制分界之前的条目。
    left.copy_from_foreign(left.begin(), begin(), piviter);
    // 搬移函数不更新长度，需按区间距离单独写回。
    left.set_size(piviter - begin());

    // 分界项随余下条目进入右侧。
    right.copy_from_foreign(right.begin(), piviter, end());
    right.set_size(end() - piviter);

    // 使用同一分界键拆分元数据，使覆盖范围与内容一致。
    auto [lmeta, rmeta] = get_meta().split_into(piviter->get_key());
    left.set_meta(lmeta);
    right.set_meta(rmeta);

    // 把右侧下界交给上层更新父节点。
    return piviter->get_key();
  }

  /**
   * merge_from
   *
   * Takes two nodes and copies their contents into *this.
   *
   * precondition: left.size() + right.size() < CAPACITY
   */
  // 将顺序相邻的两段内容合入容量足够的空节点。
  void merge_from(
    const FixedKVNodeLayout &left,
    const FixedKVNodeLayout &right)
  {
    // 从当前尾后位置写入左节点全部条目。
    copy_from_foreign(
      end(),
      left.begin(),
      left.end());
    // 先更新长度，下一次取尾后位置才能接在左段之后。
    set_size(left.get_size());
    // 按键序追加整个右节点。
    copy_from_foreign(
      end(),
      right.begin(),
      right.end());
    // 合并后写回总条目数与两段共同覆盖的范围。
    set_size(left.get_size() + right.get_size());
    set_meta(Meta::merge_from(left.get_meta(), right.get_meta()));
  }

  // 把两节点视作一个有序序列，计算新左节点应保留的条目数。
  static uint32_t get_balance_pivot_idx(
    const FixedKVNodeLayout &left,
    const FixedKVNodeLayout &right)
  {
    auto l_size = left.get_size();
    auto r_size = right.get_size();
    auto total = l_size + r_size;
    // 总数为奇数时多出的一项留给新右节点。
    auto pivot_idx = total / 2;
    // 要求切点严格介于两侧原长度之间，已均衡的输入不适用。
    assert(pivot_idx > std::min(l_size, r_size)
      && pivot_idx < std::max(l_size, r_size));
    return pivot_idx;
  }

  /**
   * balance_into_new_nodes
   *
   * Takes the contents of left and right and copies them into
   * replacement_left and replacement_right such that the size
   * of both are balanced.
   */
  // 将相邻节点重新分配到两个空节点，返回新的右侧下界。
  static K balance_into_new_nodes(
    const FixedKVNodeLayout &left,
    const FixedKVNodeLayout &right,
    uint32_t pivot_idx,
    FixedKVNodeLayout &replacement_left,
    FixedKVNodeLayout &replacement_right)
  {
    // 排除切点与任一原长度重合的输入。
    assert(pivot_idx != left.get_size() && pivot_idx != right.get_size());
    auto total = left.get_size() + right.get_size();
    // 全局切点落在右侧时须扣除整个左段长度才能取键。
    auto replacement_pivot = pivot_idx >= left.get_size() ?
      right.iter_idx(pivot_idx - left.get_size())->get_key() :
      left.iter_idx(pivot_idx)->get_key();

    // 切点在旧左节点内时，把它的尾段迁往新右节点。
    if (pivot_idx < left.get_size()) {
      // 左侧仅保留切点之前的前缀。
      replacement_left.copy_from_foreign(
	replacement_left.end(),
	left.begin(),
	left.iter_idx(pivot_idx));
      replacement_left.set_size(pivot_idx);

      // 旧左节点的剩余项成为新右节点的开头。
      replacement_right.copy_from_foreign(
	replacement_right.end(),
	left.iter_idx(pivot_idx),
	left.end());

      // 先登记已复制的尾段长度，避免追加时覆盖它。
      replacement_right.set_size(left.get_size() - pivot_idx);
      // 把旧右节点全部接到迁来的条目之后。
      replacement_right.copy_from_foreign(
	replacement_right.end(),
	right.begin(),
	right.end());
      // 总数扣除左侧保留量就是右侧最终长度。
      replacement_right.set_size(total - pivot_idx);
    } else {
      // 切点在旧右节点内时，先完整保留旧左节点。
      replacement_left.copy_from_foreign(
	replacement_left.end(),
	left.begin(),
	left.end());
      // 更新追加位置以接收右节点的前缀。
      replacement_left.set_size(left.get_size());

      // 从右侧补足新左节点缺少的条目。
      replacement_left.copy_from_foreign(
	replacement_left.end(),
	right.begin(),
	right.iter_idx(pivot_idx - left.get_size()));
      replacement_left.set_size(pivot_idx);

      // 从切点开始的剩余条目构成新右节点。
      replacement_right.copy_from_foreign(
	replacement_right.end(),
	right.iter_idx(pivot_idx - left.get_size()),
	right.end());
      replacement_right.set_size(total - pivot_idx);
    }

    // 以实际分界键重算两个目标节点的范围。
    auto [lmeta, rmeta] = Meta::rebalance(
      left.get_meta(), right.get_meta(), replacement_pivot);
    replacement_left.set_meta(lmeta);
    replacement_right.set_meta(rmeta);
    // 上层用新下界替换原来的分隔键。
    return replacement_pivot;
  }

private:
  // 在预留数组内开出一个槽，调用方须提前处理满节点。
  void insert(
    iterator iter,
    const K &key,
    const V &val) {
    // 开启不变量检查时验证插入点两侧的严格顺序和剩余容量。
    if (VALIDATE_INVARIANTS) {
      // 非首位必须大于前驱，禁止重复键。
      if (iter != begin()) {
	assert((iter - 1)->get_key() < key);
      }
      // 非尾插还必须小于即将右移的当前键。
      if (iter != end()) {
	assert(iter->get_key() > key);
      }
      // 至少留出一个空槽才能容纳右移后的末项。
      assert(get_size() < CAPACITY);
    }
    // 将插入点至末尾的两个数组区间同步右移。
    copy_from_local(iter + 1, iter, end());
    // 在新空槽写齐键和值后再扩大有效范围。
    iter->set_key(key);
    iter->set_val(val);
    set_size(get_size() + 1);
  }

  // 更新要求指向已有项，只改值并保持键序和长度。
  void update(
    iterator iter,
    V val) {
    assert(iter != end());
    iter->set_val(val);
  }

  // 在不搬移条目的前提下同时替换键和值。
  void replace(
    iterator iter,
    const K &key,
    const V &val) {
    // 尾后位置没有可替换的条目。
    assert(iter != end());
    // 开启校验时用原槽两侧的邻居约束新键。
    if (VALIDATE_INVARIANTS) {
      // 首项没有前驱，其他项须保持严格递增。
      if (iter != begin()) {
	assert((iter - 1)->get_key() < key);
      }
      // 末项没有后继，其他项不能越过下一键。
      if ((iter + 1) != end()) {
	assert((iter + 1)->get_key() > key);
      }
    }
    // 按相同槽号写入新键值，条目总数不变。
    iter->set_key(key);
    iter->set_val(val);
  }

  // 删除已有项并把后继整体左移一格。
  void remove(iterator iter) {
    // 禁止删除尾后槽，避免有效长度下溢。
    assert(iter != end());
    // 删除末项时源区间为空，无需特殊搬移分支。
    copy_from_local(iter, iter + 1, end());
    // 缩短有效范围即可，旧尾槽的字节不会被清零。
    set_size(get_size() - 1);
  }

  /**
   * get_key_ptr
   *
   * Get pointer to start of key array
   */
  // 第四段是连续键数组的可写起点。
  KINT *get_key_ptr() {
    return layout.template Pointer<3>(buf);
  }
  // 只读访问保留键的内部表示，供迭代器解码。
  const KINT *get_key_ptr() const {
    return layout.template Pointer<3>(buf);
  }

  // 按段逆序串接校验，每段以上一段的结果为初值。
  template <size_t N>
  uint32_t calc_phy_checksum_iteratively(uint32_t crc) const {
    // 到达第零段就返回，避免把校验字段自身算入。
    if constexpr (N == 0) {
      return crc;
    } else {
      // 长度参数按字节计，这里却直接传入元素数，例如四字节的条目数字段只取一个字节。
      uint32_t r = ceph_crc32c(
	crc,
	(unsigned char const *)layout.template Pointer<N>(buf),
	layout.template Size<N>());
      // 将当前结果传给前一段，直到越过有效条目数字段。
      return calc_phy_checksum_iteratively<N-1>(r);
    }
  }

  /**
   * get_val_ptr
   *
   * Get pointer to start of val array
   */
  // 第五段起点由完整键数组容量决定，不随有效数变化。
  VINT *get_val_ptr() {
    return layout.template Pointer<4>(buf);
  }
  // 从只读节点取得内部值数组，禁止通过该指针写入。
  const VINT *get_val_ptr() const {
    return layout.template Pointer<4>(buf);
  }

  /**
   * node_resolve/unresolve_vals
   *
   * If the representation for values depends in some way on the
   * node in which they are located, users may implement
   * resolve/unresolve to enable copy_from_foreign to handle that
   * transition.
   */
  // 由源节点解释已复制的相对值，位置无关的值沿用空实现。
  virtual void node_resolve_vals(iterator from, iterator to) const {}
  // 由目标节点按新基址重新编码，默认无需转换。
  virtual void node_unresolve_vals(iterator from, iterator to) const {}

  /**
   * copy_from_foreign
   *
   * Copies entries from [from_src, to_src) to tgt.
   *
   * tgt and from_src must be from different nodes.
   * from_src and to_src must be from the same node.
   */
  // 在不同节点间复制半开区间，目标空间及长度更新由调用方负责。
  static void copy_from_foreign(
    iterator tgt,
    const_iterator from_src,
    const_iterator to_src) {
    // 目标须独立于源节点，源区间两端须使用同一块存储。
    assert(tgt->node != from_src->node);
    assert(to_src->node == from_src->node);
    // 用值区字节指针之差确定复制长度。
    memcpy(
      tgt->get_val_ptr(), from_src->get_val_ptr(),
      to_src->get_val_ptr() - from_src->get_val_ptr());
    // 键的宽度可能不同，按键区端点另算字节数。
    memcpy(
      tgt->get_key_ptr(), from_src->get_key_ptr(),
      to_src->get_key_ptr() - from_src->get_key_ptr());
    // 先用源节点的基址解释目标副本中的相对地址。
    from_src->node->node_resolve_vals(tgt, tgt + (to_src - from_src));
    // 再以目标节点为基准转换同一段副本，源内容保持不变。
    tgt->node->node_unresolve_vals(tgt, tgt + (to_src - from_src));
  }

  /**
   * copy_from_local
   *
   * Copies entries from [from_src, to_src) to tgt.
   *
   * tgt, from_src, and to_src must be from the same node.
   */
  // 节点内插删可能使源和目标重叠，两个数组都要允许重叠搬移。
  static void copy_from_local(
    iterator tgt,
    iterator from_src,
    iterator to_src) {
    // 三个位置必须同属一节点，才可省略相对地址转换。
    assert(tgt->node == from_src->node);
    assert(to_src->node == from_src->node);
    // 按值槽的实际字节宽度搬移整个区间。
    memmove(
      tgt->get_val_ptr(), from_src->get_val_ptr(),
      to_src->get_val_ptr() - from_src->get_val_ptr());
    // 同步移动相同条目数的键，保持两数组下标配对。
    memmove(
      tgt->get_key_ptr(), from_src->get_key_ptr(),
      to_src->get_key_ptr() - from_src->get_key_ptr());
  }
};

}
