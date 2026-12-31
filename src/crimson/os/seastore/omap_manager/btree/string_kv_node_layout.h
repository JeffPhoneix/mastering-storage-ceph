// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <iostream>
#include <string>

#include "include/byteorder.h"
#include "include/denc.h"
#include "include/encoding.h"

#include "crimson/common/layout.h"
#include "crimson/common/fixed_kv_node_layout.h"
#include "crimson/os/seastore/omap_manager.h"
#include "crimson/os/seastore/omap_manager/btree/omap_types.h"

namespace crimson::os::seastore::omap_manager {
// 内部节点按分隔键定位子树，增量重放接口只需预先声明布局类型。
class StringKVInnerNodeLayout;
// 叶节点直接保存键值字节，使用另一种增量载荷。
class StringKVLeafNodeLayout;

/**
 * copy_from_foreign
 *
 * Copy from another node entries to this node.
 * [from_src, to_src) is another node entry range.
 * tgt is this node entry to copy to.
 * tgt and from_src must be from different nodes.
 * from_src and to_src must be in the same node.
 */
// 分裂、合并和再平衡都由调用方准备目标空间并在复制后更新条目数。
template <typename iterator, typename const_iterator>
static void copy_from_foreign(
  iterator tgt,
  const_iterator from_src,
  const_iterator to_src) {
  // 两次直接复制要求源和目标分属不同节点，源区间的两端必须共用一个块尾。
  assert(tgt->node != from_src->node);
  assert(to_src->node == from_src->node);
  // 空区间没有描述符或变长数据需要迁移。
  if (from_src == to_src)
    return;

  // 槽号越大，数据地址越低，故用起点右边界减去终点右边界求字节数。
  auto to_copy = from_src->get_right_ptr_end() - to_src->get_right_ptr_end();
  // 此路径要求非空区间的变长数据合计至少占一个字节。
  assert(to_copy > 0);
  // 从低地址开始整段复制，使数据紧贴目标已有前缀。
  memcpy(
    tgt->get_right_ptr_end() - to_copy,
    to_src->get_right_ptr_end(),
    to_copy);
  // 左侧定长描述符按槽号正序排列，指针差已按字节计量。
  memcpy(
    tgt->get_node_key_ptr(),
    from_src->get_node_key_ptr(),
    to_src->get_node_key_ptr() - from_src->get_node_key_ptr());

  // 描述符记录距块尾的距离，换节点后需补上两端已有前缀的字节差。
  auto offset_diff = tgt->get_right_offset_end() - from_src->get_right_offset_end();
  // 目标计数尚未更新，按源槽数限定修正范围。
  for (auto i = tgt; i != tgt + (to_src - from_src); ++i) {
    // 逐项平移累计偏移，保留长度和内部节点的子块地址。
    i->update_offset(offset_diff);
  }
}

/**
 * copy_from_local
 *
 * Copies entries from [from_src, to_src) to tgt.
 * tgt, from_src, and to_src must be from the same node.
 */
// 在同一节点内移动后缀，槽位差决定描述符位移，len 只计变长区的字节。
template <typename iterator>
static void copy_from_local(
  unsigned len,
  iterator tgt,
  iterator from_src,
  iterator to_src) {
  // 三个位置必须共享同一缓冲区，才能按相对位置判断搬移方向。
  assert(tgt->node == from_src->node);
  assert(to_src->node == from_src->node);

  // 在改写描述符前保存原数据区低端及描述符区高端，删除时从这里清空空位。
  auto end = to_src->get_right_ptr_end();
  auto key_end = to_src->get_node_key_ptr();
  // 删除时源槽在目标之后，两者的字节差就是腾出的描述符空间。
  auto key_len = from_src->get_node_key_ptr() - tgt->get_node_key_ptr();

  // 即使删除末项使后缀为空，后面仍需清零腾出的两段空间。
  auto to_copy = from_src->get_right_ptr_end() - to_src->get_right_ptr_end();
  assert(to_copy >= 0);
  // 插入时槽号增大，数据向低地址移，删除时数据向块尾收拢。
  int adjust_offset = tgt > from_src? -len : len;
  // 同块内源和目标可能重叠，先按旧偏移移动变长数据。
  memmove(to_src->get_right_ptr_end() + adjust_offset,
          to_src->get_right_ptr_end(),
          to_copy);

  // 删除后清零原数据区低端，使批量删除和逐键重放留下相同的空闲字节。
  if (from_src > tgt) {   //keep same content for rm_key and rm_keyrange in case replay has crc error
    memset(end, 0, len);
  }
  // 先在源槽修正距块尾的偏移，地址增加时距离相应减小。
  for ( auto ite = from_src; ite < to_src; ite++) {
      ite->update_offset(-adjust_offset);
  }
  // 将修正后的描述符一起移到目标槽，避免覆盖尚未读取的源槽。
  memmove(tgt->get_node_key_ptr(), from_src->get_node_key_ptr(),
          to_src->get_node_key_ptr() - from_src->get_node_key_ptr());
  // 仅删除会在描述符数组末端留下旧内容，插入的空位由新条目覆盖。
  if (from_src > tgt) {
    memset(key_end - key_len, 0, key_len);
  }
}

// 内部节点增量以分隔键标识子树，槽号会随前序操作变化。
struct delta_inner_t {
  // 操作码决定重放时新增路由、改写地址还是移除路由。
  enum class op_t : uint_fast8_t {
    INSERT,
    UPDATE,
    REMOVE,
  } op;
  // 保存完整下界键，允许用空串表示树的起始下界。
  std::string key;
  // 子节点逻辑地址按块计量，删除时用空块偏移占位。
  laddr_block_offset_t block_offset;

  // 第一版编码固定按操作、键、块偏移排列，删除也保留第三个字段。
  DENC(delta_inner_t, v, p) {
    DENC_START(1, 1, p);
    denc(v.op, p);
    denc(v.key, p);
    denc(v.block_offset, p);
    DENC_FINISH(p);
  }

  // 直接修改恢复中的内部节点，避免再次生成增量。
  void replay(StringKVInnerNodeLayout &l);
  // 只有操作、分隔键和地址载荷均一致才视为同一条记录。
  bool operator==(const delta_inner_t &rhs) const {
    return op == rhs.op &&
           key == rhs.key &&
           block_offset == rhs.block_offset;
  }
};
}
// 为内部节点记录提供增量序列所用的编解码入口。
WRITE_CLASS_DENC(crimson::os::seastore::omap_manager::delta_inner_t)

namespace crimson::os::seastore::omap_manager {
// 叶增量保存业务键值，重放时无需知道原先的物理位置。
struct delta_leaf_t {
  // 编码支持三种操作，常规覆盖写会拆成删除和插入两条记录。
  enum class op_t : uint_fast8_t {
    INSERT,
    UPDATE,
    REMOVE,
  } op;
  // 以键重新查找当前槽位，避免沿用搬移前的位置。
  std::string key;
  // 插入和更新携带完整值，删除携带空列表，由操作码区分空值写入。
  ceph::bufferlist val;

  // 叶记录按第一版格式依次编解码操作、键和值。
  DENC(delta_leaf_t, v, p) {
    DENC_START(1, 1, p);
    denc(v.op, p);
    denc(v.key, p);
    denc(v.val, p);
    DENC_FINISH(p);
  }

  // 在已恢复前序操作的叶节点上执行一条记录。
  void replay(StringKVLeafNodeLayout &l);
  // 比较时连同值内容一起核对，不能只看键和操作。
  bool operator==(const delta_leaf_t &rhs) const {
    return op == rhs.op &&
      key == rhs.key &&
      val == rhs.val;
  }
};
}
// 让叶节点的增量序列能够编码和解码单条记录。
WRITE_CLASS_DENC(crimson::os::seastore::omap_manager::delta_leaf_t)

namespace crimson::os::seastore::omap_manager {
// 每个内部节点单独积累路由变化，交给节点的 get_delta 编码。
class delta_inner_buffer_t {
  // 按产生顺序保留操作，同一分隔键可能先删除再插入。
  std::vector<delta_inner_t> buffer;
public:
  // 节点据此跳过空增量的编码。
  bool empty() const {
    return buffer.empty();
  }
  // 为新子树保存下界键和对应逻辑块偏移。
  void insert(
    const std::string &key,
    laddr_block_offset_t block_offset) {
    buffer.push_back(
      delta_inner_t{
        delta_inner_t::op_t::INSERT,
        key,
        block_offset
      });
  }
  // 记录已有下界的新指向，重放时该键必须仍存在。
  void update(
    const std::string &key,
    laddr_block_offset_t block_offset) {
    buffer.push_back(
      delta_inner_t{
	delta_inner_t::op_t::UPDATE,
	key,
	block_offset
      });
  }
  // 删除只需保存下界，旧子节点的引用由树层另行处理。
  void remove(const std::string &key) {
    buffer.push_back(
      delta_inner_t{
	delta_inner_t::op_t::REMOVE,
	key,
	// 空偏移仅填充编码字段，重放删除不读取此地址。
	LADDR_BLOCK_OFFSET_NULL
      });
  }

  // 在同一节点上顺序应用整批路由变化。
  void replay(StringKVInnerNodeLayout &node) {
    // 每次查找都依赖上一条记录完成后的键序和槽位。
    for (auto &i: buffer) {
      i.replay(node);
    }
  }

  // 节点取走编码结果后清空待记录队列，此时还不能据此判断事务已提交。
  void clear() {
    buffer.clear();
  }

  // 将有序向量整体封装为第一版内部节点增量。
  DENC(delta_inner_buffer_t, v, p) {
    DENC_START(1, 1, p);
    denc(v.buffer, p);
    DENC_FINISH(p);
  }

  // 向量比较同时检查操作次序和各条路由载荷。
  bool operator==(const delta_inner_buffer_t &rhs) const {
    return buffer == rhs.buffer;
  }
};
}
// 供内部节点的 get_delta 和 apply_delta 读写整批记录。
WRITE_CLASS_DENC(crimson::os::seastore::omap_manager::delta_inner_buffer_t)

namespace crimson::os::seastore::omap_manager {
// 叶节点将本次修改积累成可顺序重放的键值操作。
class delta_leaf_buffer_t {
  // 保留重复出现的键，使删除后重插的顺序可恢复。
  std::vector<delta_leaf_t> buffer;
public:
  // 没有待写操作时，节点可直接返回空字节串。
  bool empty() const {
    return buffer.empty();
  }
  // 追加完整键值供恢复时重新计算槽位和长度。
  void insert(
    const std::string &key,
    const ceph::bufferlist &val) {
    buffer.push_back(
      delta_leaf_t{
        delta_leaf_t::op_t::INSERT,
        key,
        val
      });
  }
  // 可单独构造更新记录，下面的 journal_leaf_update 使用另一条记录路径。
  void update(
    const std::string &key,
    const ceph::bufferlist &val) {
    buffer.push_back(
      delta_leaf_t{
        delta_leaf_t::op_t::UPDATE,
	key,
	val
      });
  }
  // 用删除操作码和键表示移除，无需保存被删的值。
  void remove(const std::string &key) {
    buffer.push_back(
      delta_leaf_t{
	delta_leaf_t::op_t::REMOVE,
	key,
	bufferlist()
      });
  }

  // 把解码出的叶操作依次施加到同一份节点内容上。
  void replay(StringKVLeafNodeLayout &node) {
    // 前一条删除可能移动后续键，每一条都要按当前布局重定位。
    for (auto &i: buffer) {
      i.replay(node);
    }
  }

  // 编码取走后释放队列中各条记录持有的键和值引用。
  void clear() {
    buffer.clear();
  }

  // 叶增量的外层版本包住整个操作序列，保留原先次序。
  DENC(delta_leaf_buffer_t, v, p) {
    DENC_START(1, 1, p);
    denc(v.buffer, p);
    DENC_FINISH(p);
  }

  // 比较完整操作序列，最终键值相同也可能经历不同的修改。
  bool operator==(const delta_leaf_buffer_t &rhs) const {
    return buffer == rhs.buffer;
  }
};
}
// 为叶节点提交和恢复提供整批增量的编解码入口。
WRITE_CLASS_DENC(crimson::os::seastore::omap_manager::delta_leaf_buffer_t)

namespace crimson::os::seastore::omap_manager {
/**
 * StringKVInnerNodeLayout
 *
 * Uses absl::container_internal::Layout for the actual key memory layout.
 *
 * The primary interface exposed is centered on the iterator
 * and related methods.
 *
 * Also included are helpers for doing splits and merges as for a btree.
 *
 * layout diagram:
 *
 * # <----------------------------- node range --------------------------------------------> #
 * #                                                         #<~># free space                #
 * # <------------- left part -----------------------------> # <~# <----- right keys  -----> #
 * #               # <------------ left keys --------------> #~> #                           #
 * #               #                         keys [2, n) |<~>#   #<~>| right keys [2, n)     #
 * #               # <--- key 0 ----> | <--- key 1 ----> |   #   #   | <- k1 -> | <-- k0 --> #
 * #               #                  |                  |   #   #   |          |            #
 * #  num_ | meta  # key | key | val  | key | key | val  |   #   #   | key      | key        #
 * #  keys | depth # off | len | laddr| off | len | laddr|   #   #   | buff     | buff       #
 * #       |       # 0   | 0   | 0    | 1   | 1   | 1    |...#...#...| key 1    | key 0      #
 * #                 |                  |                            | <- off --+----------> #
 * #                 |                  |                                  ^    | <- off --> #
 *                   |                  |                                  |          ^
 *                   |                  +----------------------------------+          |
 *                   +----------------------------------------------------------------+
 */
// 内部节点从块头向后排路由描述符，从固定块尾向前紧排分隔键。
class StringKVInnerNodeLayout {
  // 借用所属区间的缓冲区，延迟绑定时先保留空指针。
  char *buf = nullptr;

  // 三段依次为小端条目数、深度和含子块偏移的描述符数组。
  using L = absl::container_internal::Layout<ceph_le32, omap_node_meta_le_t, omap_inner_key_le_t>;
  // 用首个描述符定位数组起点，实际槽数另从块头读取。
  static constexpr L layout{1, 1, 1}; // = L::Partial(1, 1, 1);
  // 允许重放绕过记录器调用私有修改方法。
  friend class delta_inner_t;
public:
  /// Bytes before the first key: capacity() == OMAP_INNER_BLOCK_SIZE - header_size()
  // 首槽相对块首的字节偏移包含布局对齐所需的空间。
  static constexpr extent_len_t header_size() {
    return layout.template Offset<2>();
  }

  // 迭代器用槽号定位路由，搬移后同一槽号可能对应别的键。
  template <bool is_const>
  class iter_t {
    friend class StringKVInnerNodeLayout;

    // 两种搬移都要同时访问描述符和变长键的边界。
    template <typename iterator, typename const_iterator>
    friend void copy_from_foreign(iterator, const_iterator, const_iterator);
    template <typename iterator>
    friend void copy_from_local(unsigned, iterator, iterator, iterator);

    // 只读迭代器通过常量节点指针访问块内容。
    using parent_t = typename crimson::common::maybe_const_t<StringKVInnerNodeLayout, is_const>::type;

    // 仅借用节点，复制迭代器不会延长节点寿命。
    mutable parent_t node;
    // 从零开始计槽，等于条目数时表示尾后位置。
    uint16_t index;

    // 把槽号绑定到所属节点，构造时不读取该槽。
    iter_t(
      parent_t parent,
      uint16_t index) : node(parent), index(index) {}

  public:
    // 向通用算法声明输入迭代器特征，实际解引用返回迭代器自身。
    using iterator_category = std::input_iterator_tag;
    using value_type = StringKVInnerNodeLayout;
    using difference_type = std::ptrdiff_t;
    using pointer = StringKVInnerNodeLayout*;
    using reference = iter_t&;

    // 复制或移动只传递节点指针和位置，不复制块内键。
    iter_t(const iter_t &) = default;
    iter_t(iter_t &&) = default;
    iter_t &operator=(const iter_t &) = default;
    iter_t &operator=(iter_t &&) = default;

    // 仅允许从可写位置转为只读位置，保留原槽号。
    operator iter_t<!is_const>() const {
      static_assert(!is_const);
      return iter_t<!is_const>(node, index);
    }

    // 解引用后仍通过当前位置的访问器读取键和子块偏移。
    iter_t &operator*() { return *this; }
    // 箭头访问直接使用迭代器提供的路由接口。
    iter_t *operator->() { return this; }

    // 后置递增保留旧槽供调用方使用。
    iter_t operator++(int) {
      auto ret = *this;
      ++index;
      return ret;
    }

    // 前置递增按键序前进一槽，允许到达尾后。
    iter_t &operator++() {
      ++index;
      return *this;
    }

    // 后置递减返回原位置，首槽不能再向前退。
    iter_t operator--(int) {
      auto ret = *this;
      assert(index > 0);
      --index;
      return ret;
    }

    // 前置递减可从尾后回到末槽，前提是节点非空。
    iter_t &operator--() {
      assert(index > 0);
      --index;
      return *this;
    }

    // 同一节点内用终点槽号减去起点槽号，反向相减会得到无符号回绕值。
    uint16_t operator-(const iter_t &rhs) const {
      assert(rhs.node == node);
      return index - rhs.index;
    }

    // 按条目数增加槽号，步长与键长无关。
    iter_t operator+(uint16_t off) const {
      return iter_t(node, index + off);
    }
    // 取前驱时由调用方保证槽号不会下溢。
    iter_t operator-(uint16_t off) const {
      return iter_t(node, index - off);
    }

    // 同一节点内槽号较小的路由排在前面。
    uint16_t operator<(const iter_t &rhs) const {
      assert(rhs.node == node);
      return index < rhs.index;
    }

    // 比较槽序可判定同块搬移是开槽还是收缩。
    uint16_t operator>(const iter_t &rhs) const {
      assert(rhs.node == node);
      return index > rhs.index;
    }

    // 位置相等要求先确认属于同一节点，再比较槽号。
    friend bool operator==(const iter_t &lhs, const iter_t &rhs) {
      assert(lhs.node == rhs.node);
      return lhs.index == rhs.index;
    }

  private:
    // 按槽取出小端描述符并转为主机表示，后续修改的是副本。
    omap_inner_key_t get_node_key() const {
      omap_inner_key_le_t kint = node->get_node_key_ptr()[index];
      return omap_inner_key_t(kint);
    }
    // 先按描述符宽度寻址，再转换为字节指针供批量搬移。
    auto get_node_key_ptr() const {
      return reinterpret_cast<
	typename crimson::common::maybe_const_t<char, is_const>::type>(
	  node->get_node_key_ptr() + index);
    }

    // 取当前键起点距固定块尾的累计字节数。
    uint32_t get_node_val_offset() const {
      return get_node_key().key_off;
    }
    // 从块尾反推键起点，尾后位置没有可读取的描述符。
    auto get_node_val_ptr() const {
      auto tail = node->buf + OMAP_INNER_BLOCK_SIZE;
      // 尾后只返回块尾哨兵，不能用它定位最后一段数据的低端。
      if (*this == node->iter_end())
        return tail;
      else {
        return tail - get_node_val_offset();
      }
    }

    // 当前键的右边界等于前一键的起点，首键直接贴着块尾。
    int get_right_offset_end() const {
      if (index == 0)
        return 0;
      else
        return (*this - 1)->get_node_val_offset();
    }
    // 将前缀累计长度换成地址，尾后位置也能表示整个键区的低端。
    auto get_right_ptr_end() const {
      return node->buf + OMAP_INNER_BLOCK_SIZE - get_right_offset_end();
    }

    // 搬移后只调整键的累计偏移，保留原路由指向。
    void update_offset(int offset) {
      static_assert(!is_const);
      auto key = get_node_key();
      // 调整后的键起点不能越过块尾。
      assert(offset + key.key_off >= 0);
      key.key_off += offset;
      // 将修改后的主机序副本写回原槽。
      set_node_key(key);
    }

    // 通过小端描述符赋值转换后再覆盖指定槽位。
    void set_node_key(omap_inner_key_t _lb) {
      static_assert(!is_const);
      omap_inner_key_le_t lb;
      lb = _lb;
      node->get_node_key_ptr()[index] = lb;
    }

    // 按已写入的长度和偏移填充分隔键，不额外保存字符串结束符。
    void set_node_val(const std::string &str) {
      static_assert(!is_const);
      // 核对键长和距块尾的距离，确保拷贝不会跨过块尾。
      assert(str.size() == get_node_key().key_len);
      assert(get_node_key().key_off >= str.size());
      assert(get_node_key().key_off < OMAP_INNER_BLOCK_SIZE);
      assert(str.size() < OMAP_INNER_BLOCK_SIZE);
      // 目标由当前槽反算，追加时须先让该槽进入有效范围。
      ::memcpy(get_node_val_ptr(), str.data(), str.size());
    }

  public:
    // 返回路由槽号，供可写副本在相同位置重建迭代器。
    uint16_t get_offset() const {
      return index;
    }

    // 按描述符长度复制键，空下界无需终止符。
    std::string get_key() const {
      return std::string(
	get_node_val_ptr(),
	get_node_key().key_len);
    }

    // 路由值取自左侧描述符，单位为逻辑块。
    laddr_block_offset_t get_val() const {
      return get_node_key().block_offset;
    }

    // 用相邻路由的下界判定哪个子节点接收目标键。
    bool contains(std::string_view key) const {
      // 尾后没有下界，不能参与区间判断。
      assert(*this != node->iter_end());
      auto next = *this + 1;
      // 最后一条路由在本节点内只需检查下界。
      if (next == node->iter_end()) {
        return get_key() <= key;
      } else {
	// 等于下一下界的键归下一子树，当前范围右端开区间。
	return (get_key() <= key) && (next->get_key() > key);
      }
    }
  };
  // 只读位置用于查询及跨节点复制的来源。
  using const_iterator = iter_t<true>;
  // 可写位置用于修正描述符和填入新键。
  using iterator = iter_t<false>;

public:
  // 在当前可写节点上按指定位置添加子树路由。
  void journal_inner_insert(
    const_iterator _iter,
    const laddr_block_offset_t block_offset,
    const std::string &key,
    delta_inner_buffer_t *recorder) {
    // 只复用查找得到的槽号，写入落在当前布局上。
    auto iter = iterator(this, _iter.index);
    // 节点提供记录器时先追加逻辑操作，空指针表示本次无需单独记录。
    if (recorder) {
      recorder->insert(
	key,
	block_offset);
    }
    // 两条路径都要立即更新内存中的键序和子块地址。
    inner_insert(iter, key, block_offset);
  }

  // 路由下界不变时只替换对应的子块偏移。
  void journal_inner_update(
    const_iterator _iter,
    const laddr_block_offset_t block_offset,
    delta_inner_buffer_t *recorder) {
    auto iter = iterator(this, _iter.index);
    // 从当前槽取键，使记录能够脱离槽号重放。
    auto key = iter->get_key();
    // 需要增量时把原下界与新地址配对。
    if (recorder) {
      recorder->update(key, block_offset);
    }
    // 定长地址可就地改写，无需移动键区。
    inner_update(iter, block_offset);
  }

  // 删除一条路由，子节点的引用计数由上层管理。
  void journal_inner_remove(
    const_iterator _iter,
    delta_inner_buffer_t *recorder) {
    auto iter = iterator(this, _iter.index);
    // 若要记录删除，必须在后缀覆盖此槽之前读出键。
    if (recorder) {
      recorder->remove(iter->get_key());
    }
    // 按当前槽压缩路由表并缩小有效范围。
    inner_remove(iter);
  }

  // 可直接绑定已有块，也允许先以空指针构造。
  StringKVInnerNodeLayout(char *buf) : buf(buf) {}

  // 延迟装入时只接受首次绑定的非空块，防止替换已有视图。
  void set_layout_buf(char *_buf) {
    assert(buf == nullptr);
    assert(_buf != nullptr);
    buf = _buf;
  }

  // 将块首小端计数转换为主机序条目数。
  uint32_t get_size() const {
    ceph_le32 &size = *layout.template Pointer<0>(buf);
    return uint32_t(size);
  }

  /**
   * set_size
   *
   * Set size representation to match size
   */
  // 按小端格式更新有效槽数，数据搬移由调用方负责。
  void set_size(uint32_t size) {
    ceph_le32 s;
    s = size;
    *layout.template Pointer<0>(buf) = s;
  }

  // 第零槽是只读遍历起点，空节点时也等于尾后。
  const_iterator iter_cbegin() const {
    return const_iterator(
      this,
      0);
  }
  // 常量布局的起点复用只读版本。
  const_iterator iter_begin() const {
    return iter_cbegin();
  }

  // 用当前计数构造只读上界，无需访问末键。
  const_iterator iter_cend() const {
    return const_iterator(
      this,
      get_size());
  }
  // 常量布局的结束位置排除在遍历区间之外。
  const_iterator iter_end() const {
    return iter_cend();
  }

  // 可写起点也用于空节点第一次插入。
  iterator iter_begin() {
    return iterator(
      this,
      0);
  }

  // 当前计数对应追加新路由的槽号。
  iterator iter_end() {
    return iterator(
      this,
      get_size());
  }

  // 由已知槽号恢复只读位置，允许表示区间右端。
  const_iterator iter_idx(uint16_t off) const {
    return const_iterator(
      this,
      off);
  }

  // 在有序槽号上二分定位首个不小于目标的分隔键。
  const_iterator string_lower_bound(std::string_view str) const {
    auto it = std::lower_bound(boost::make_counting_iterator<uint16_t>(0),
                               boost::make_counting_iterator<uint16_t>(get_size()),
                               str,
                               [this](uint16_t i, std::string_view str) {
                                 // 仅为本次探测的槽读取变长键。
                                 const_iterator iter(this, i);
                                 return iter->get_key() < str;
                               });
    // 所有键都较小时返回计数对应的尾后位置。
    return const_iterator(this, *it);
  }

  // 复用只读二分结果，在本节点上构造可写插入点。
  iterator string_lower_bound(std::string_view str) {
    const auto &tref = *this;
    return iterator(this, tref.string_lower_bound(str).index);
  }

  // 查找首个严格大于目标的分隔键，前驱可用于定位所属子树。
  const_iterator string_upper_bound(std::string_view str) const {
    auto it = std::upper_bound(boost::make_counting_iterator<uint16_t>(0),
                               boost::make_counting_iterator<uint16_t>(get_size()),
                               str,
                               [this](std::string_view str, uint16_t i) {
                                 const_iterator iter(this, i);
                                 // 目标等于探测键时继续向右找。
                                 return str < iter->get_key();
                               });
    return const_iterator(this, *it);
  }

  // 保留严格上界的槽号供可写路径使用。
  iterator string_upper_bound(std::string_view str) {
    const auto &tref = *this;
    return iterator(this, tref.string_upper_bound(str).index);
  }

  // 精确查找路由，不能把下一个更大的下界当作命中。
  const_iterator find_string_key(std::string_view str) const {
    auto it = string_lower_bound(str);
    // 先排除尾后，再读键确认相等。
    return (it != iter_cend() && it.get_key() == str) ? it : iter_cend();
  }

  // 将精确查找结果转回可写位置，未命中仍为尾后。
  iterator find_string_key(std::string_view str) {
    const auto &tref = *this;
    return iterator(this, tref.find_string_key(str).index);
  }

  // 非空节点按变长键字节选择分界，定长描述符不参与取半。
  const_iterator get_split_pivot() const {
    // 末槽偏移涵盖从首键到末键的所有键字节。
    uint32_t total_size = omap_inner_key_t(
      get_node_key_ptr()[get_size()-1]).key_off;
    uint32_t pivot_size = total_size / 2;
    uint32_t size = 0;
    // 按键序累加长度，找到第一次达到向下取整半数的槽。
    for (auto ite = iter_begin(); ite < iter_end(); ite++) {
      auto node_key = ite->get_node_key();
      size += node_key.key_len;
      // 达标的键本身归右节点，左侧字节数可能不足一半。
      if (size >= pivot_size){
        return ite;
      }
    }
    // 未找到分界时返回尾后，由分裂入口检查。
    return iter_end();
  }


  /**
   * get_meta/set_meta
   *
   * Enables stashing a templated type within the layout.
   * Cannot be modified after initial write as it is not represented
   * in delta_t
   */
  // 从计数后的元数据读取本层深度。
  omap_node_meta_t get_meta() const {
    omap_node_meta_le_t &metaint = *layout.template Pointer<1>(buf);
    return omap_node_meta_t(metaint);
  }
  // 初始化新块时写入深度，路由增量无法恢复单独的深度变动。
  void set_meta(const omap_node_meta_t &meta) {
    *layout.template Pointer<1>(buf) = omap_node_meta_le_t(meta);
  }

  // 统计头部以外的路由占用字节。
  uint32_t used_space() const {
    uint32_t count = get_size();
    // 非空时末槽累计键长加上所有定长描述符即为占用量。
    if (count) {
      omap_inner_key_t last_key = omap_inner_key_t(get_node_key_ptr()[count-1]);
      return last_key.key_off + count * sizeof(omap_inner_key_le_t);
    } else {
      // 空节点没有可访问的末槽，数据占用为零。
      return 0;
    }
  }

  // 两端已用空间之间的空隙可同时容纳新槽和键。
  uint32_t free_space() const {
    return capacity() - used_space();
  }

  // 从固定块长扣除首槽之前的头部及对齐字节。
  uint16_t capacity() const {
    return OMAP_INNER_BLOCK_SIZE
      - (reinterpret_cast<char*>(layout.template Pointer<2>(buf))
      - reinterpret_cast<char*>(layout.template Pointer<0>(buf)));
  }

  // 新路由必须同时放得下描述符和键，恰好放满仍可插入。
  bool is_overflow(size_t ksize) const {
    return free_space() < (sizeof(omap_inner_key_le_t) + ksize);
  }

  // 合并只搬入另一节点的数据部分，不重复计算头部。
  bool is_overflow(const StringKVInnerNodeLayout &rhs) const {
    return free_space() < rhs.used_space();
  }

  // 空闲严格超过容量的一半才向树层报告占用不足。
  bool below_min() const {
    return free_space() > (capacity() / 2);
  }

  // 按逻辑路由比较节点，不比较深度或空闲区残留字节。
  bool operator==(const StringKVInnerNodeLayout &rhs) const {
    // 槽数不同即可判定路由序列不同。
    if (get_size() != rhs.get_size()) {
      return false;
    }

    auto iter = iter_begin();
    auto iter2 = rhs.iter_begin();
    // 同步遍历两侧，任一分隔键或子块偏移不同即结束比较。
    while (iter != iter_end()) {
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
  // 将原路由分到两个新块，返回父节点需要的右侧下界。
  std::string split_into(
    StringKVInnerNodeLayout &left,
    StringKVInnerNodeLayout &right) const {
    // 分界必须指向实际键，尾后无法提供父路由。
    auto piviter = get_split_pivot();
    assert(piviter != iter_end());

    // 左块只接收分界之前的路由，复制后按槽距写入计数。
    copy_from_foreign(left.iter_begin(), iter_begin(), piviter);
    left.set_size(piviter - iter_begin());

    // 右块从分界键开始复制，偏移重新以自身块尾为基准。
    copy_from_foreign(right.iter_begin(), piviter, iter_end());
    right.set_size(iter_end() - piviter);

    // 两个新兄弟继承原深度，父层是否增高由树层决定。
    auto [lmeta, rmeta] = get_meta().split_into();
    left.set_meta(lmeta);
    right.set_meta(rmeta);

    // 分界键仍保留在右块，返回一份供父层使用。
    return piviter->get_key();
  }

  /**
   * merge_from
   *
   * Takes two nodes and copies their contents into *this.
   *
   * precondition: left.size() + right.size() < CAPACITY
   */
  // 将能装入同一空块的相邻路由按左、右顺序拼接。
  void merge_from(
    const StringKVInnerNodeLayout &left,
    const StringKVInnerNodeLayout &right) {
    // 先复制低键区，使目标前缀与左节点一致。
    copy_from_foreign(
      iter_end(),
      left.iter_begin(),
      left.iter_end());
    // 更新尾后槽，第二次复制才能接在左侧键区之后。
    set_size(left.get_size());

    // 追加高键区时按已复制的键字节修正右侧偏移。
    copy_from_foreign(
      iter_end(),
      right.iter_begin(),
      right.iter_end());
    // 两段路由都已就位，写入总槽数。
    set_size(left.get_size() + right.get_size());
    // 合并元数据时校验两节点同深度。
    set_meta(omap_node_meta_t::merge_from(left.get_meta(), right.get_meta()));
  }

  // 为两个非空兄弟选择新右节点在拼接序列中的首槽号。
  static std::optional<uint32_t> get_balance_pivot_idx(
    const StringKVInnerNodeLayout &left,
    const StringKVInnerNodeLayout &right)
  {
    // 分别从末槽取累计键长，分界按键字节而非路由条数计算。
    uint32_t left_size = omap_inner_key_t(
      left.get_node_key_ptr()[left.get_size()-1]).key_off;
    uint32_t right_size = omap_inner_key_t(
      right.get_node_key_ptr()[right.get_size()-1]).key_off;
    uint32_t total = left_size + right_size;
    uint32_t pivot_size = total / 2;
    uint32_t pivot_idx = 0;
    // 半数落在左侧内部时，要把左侧后缀划给右侧。
    if (pivot_size < left_size) {
      uint32_t size = 0;
      // 从左侧首键累计到首次达到阈值，当前槽就是新边界。
      for (auto ite = left.iter_begin(); ite < left.iter_end(); ite++) {
        auto node_key = ite->get_node_key();
        size += node_key.key_len;
        if (size >= pivot_size){
          pivot_idx = ite.get_offset();
          break;
        }
      }
    } else {
      // 半数落在右侧或原边界时，扣除左侧全部键长再查找。
      uint32_t more_size = pivot_size - left_size;
      uint32_t size = 0;
      // 从右侧重新累计，差额为零时首槽即可达标。
      for (auto ite = right.iter_begin(); ite < right.iter_end(); ite++) {
        auto node_key = ite->get_node_key();
        size += node_key.key_len;
        if (size >= more_size){
          // 加上左节点槽数，把右侧局部下标转换为拼接下标。
          pivot_idx = ite.get_offset() + left.get_size();
          break;
        }
      }
    }
    // 边界未移动时返回空值，调用方可直接结束而无需分配替换块。
    return pivot_idx == left.get_size()
      ? std::nullopt
      : std::make_optional<uint32_t>(pivot_idx);
  }

  /**
   * balance_into_new_nodes
   *
   * Takes the contents of left and right and copies them into
   * replacement_left and replacement_right such that
   * the size of replacement_left just >= 1/2 of (left + right)
   */
  // 按选定的全局槽号重建两个兄弟，并返回父路由的新分隔键。
  static std::string balance_into_new_nodes(
    const StringKVInnerNodeLayout &left,
    const StringKVInnerNodeLayout &right,
    uint32_t pivot_idx,
    StringKVInnerNodeLayout &replacement_left,
    StringKVInnerNodeLayout &replacement_right)
  {
    // 两边同时低于最低占用时可合并，不应走此再平衡路径。
    ceph_assert(!(left.below_min() && right.below_min()));
    // 用与选点相同的累计键长判断需要跨节点搬移的方向。
    uint32_t left_size = omap_inner_key_t(left.get_node_key_ptr()[left.get_size()-1]).key_off;
    uint32_t right_size = omap_inner_key_t(right.get_node_key_ptr()[right.get_size()-1]).key_off;
    uint32_t total = left_size + right_size;
    uint32_t pivot_size = total / 2;

    // 在原节点中取新右侧首键，落在右侧时先换回局部槽号。
    auto replacement_pivot = pivot_idx >= left.get_size() ?
      right.iter_idx(pivot_idx - left.get_size())->get_key() :
      left.iter_idx(pivot_idx)->get_key();

    // 分界落在原左块时，新左块只保留分界之前的前缀。
    if (pivot_size < left_size) {
      copy_from_foreign(
        replacement_left.iter_end(),
        left.iter_begin(),
        left.iter_idx(pivot_idx));
      // 新左块的槽数恰好等于全局分界下标。
      replacement_left.set_size(pivot_idx);

      // 原左块从分界开始的后缀成为新右块的第一段。
      copy_from_foreign(
        replacement_right.iter_end(),
        left.iter_idx(pivot_idx),
        left.iter_end());
      // 先更新计数，确保下一段追加到刚搬来的后缀之后。
      replacement_right.set_size(left.get_size() - pivot_idx);

      // 在新右块后面接上原右块全部路由。
      copy_from_foreign(
        replacement_right.iter_end(),
        right.iter_begin(),
        right.iter_end());
      // 右侧总数等于两块原有槽数减去新左块槽数。
      replacement_right.set_size(right.get_size() + left.get_size()- pivot_idx);
    } else {
      // 分界落在原右块时，先将整个原左块复制为前缀。
      copy_from_foreign(
        replacement_left.iter_end(),
        left.iter_begin(),
        left.iter_end());
      // 让下一次追加从原左块末键之后开始。
      replacement_left.set_size(left.get_size());

      // 仅追加右侧分界之前的路由，分界槽仍归右侧。
      copy_from_foreign(
        replacement_left.iter_end(),
        right.iter_begin(),
        right.iter_idx(pivot_idx - left.get_size()));
      // 两段合起来占据全局分界之前的全部槽。
      replacement_left.set_size(pivot_idx);

      // 从右侧局部分界起复制剩余路由到新右块。
      copy_from_foreign(
        replacement_right.iter_end(),
        right.iter_idx(pivot_idx - left.get_size()),
        right.iter_end());
      // 写入剩余条目数，使尾后位置与新分界一致。
      replacement_right.set_size(right.get_size() + left.get_size() - pivot_idx);
    }

    // 校验同层关系并将深度写入两个替换节点。
    auto [lmeta, rmeta] = omap_node_meta_t::rebalance(
      left.get_meta(), right.get_meta());
    replacement_left.set_meta(lmeta);
    replacement_right.set_meta(rmeta);
    // 父层据此替换右子树的下界。
    return replacement_pivot;
  }

private:
  // 在预留容量的节点中插入唯一分隔键和子块地址。
  void inner_insert(
    iterator iter,
    const std::string &key,
    laddr_block_offset_t val) {
    // 有前驱时新键必须严格大于它。
    if (iter != iter_begin()) {
      assert((iter - 1)->get_key() < key);
    }
    // 有后继时新键必须严格小于它，排除重复路由。
    if (iter != iter_end()) {
      assert(iter->get_key() > key);
    }
    // 空间不足时应由树层先分裂，此处没有分配新块的分支。
    assert(!is_overflow(key.size()));

    // 中间插入要给后缀让出一个描述符和新键所占字节，追加无需搬移。
    if (iter != iter_end()) {
      copy_from_local(key.size(), iter + 1, iter, iter_end());
    }

    // 键长按字节保存，子块地址直接写入定长描述符。
    omap_inner_key_t nkey;
    nkey.key_len = key.size();
    nkey.block_offset = val;
    // 非首键紧靠前驱的低地址端，所以距块尾的距离累加本键长度。
    if (iter != iter_begin()) {
      auto pkey = (iter - 1).get_node_key();
      nkey.key_off = nkey.key_len + pkey.key_off;
    } else {
      // 首键以块尾为右边界，空下界的偏移可为零。
      nkey.key_off = nkey.key_len;
    }

    // 先写描述符，再把新槽计入有效范围。
    iter->set_node_key(nkey);
    set_size(get_size() + 1);
    // 此时追加位置已不再是尾后，可由新偏移定位键字节。
    iter->set_node_val(key);
  }

  // 将已有路由改指另一逻辑块，保留键长和键位置。
  void inner_update(
    iterator iter,
    laddr_block_offset_t block_offset) {
    // 更新必须命中有效槽，不能借尾后位置创建路由。
    assert(iter != iter_end());
    auto node_key = iter->get_node_key();
    node_key.block_offset = block_offset;
    // 只把改过子块地址的描述符写回。
    iter->set_node_key(node_key);
  }

  // 删除指定路由并保持剩余键序不变。
  void inner_remove(iterator iter) {
    assert(iter != iter_end());
    // 仅有后继时才压缩后缀，删除末路由直接缩短计数。
    if ((iter + 1) != iter_end())
      copy_from_local(iter->get_node_key().key_len, iter, iter + 1, iter_end());
    // 尾后位置前移一槽，旧末槽内容不再参与查询。
    set_size(get_size() - 1);
  }

  /**
   * get_key_ptr
   *
   * Get pointer to start of key array
   */
  // 依实际条目数构造布局，取得可写路由数组首址。
  omap_inner_key_le_t *get_node_key_ptr() {
    return L::Partial(1, 1, get_size()).template Pointer<2>(buf);
  }
  // 只读访问沿用相同的头部和对齐规则。
  const omap_inner_key_le_t *get_node_key_ptr() const {
    return L::Partial(1, 1, get_size()).template Pointer<2>(buf);
  }

};

/**
 * StringKVLeafNodeLayout
 *
 * layout diagram:
 *
 * # <----------------------------- node range -------------------------------------------------> #
 * #                                                       #<~># free space                       #
 * # <------------- left part ---------------------------> # <~# <----- right key-value pairs --> #
 * #               # <------------ left keys ------------> #~> #                                  #
 * #               #                       keys [2, n) |<~>#   #<~>| right kvs [2, n)             #
 * #               # <--- key 0 ---> | <--- key 1 ---> |   #   #   | <-- kv 1 --> | <-- kv 0 -->  #
 * #               #                 |                 |   #   #   |              |               #
 * # num_ | meta   # key | key | val | key | key | val |   #   #   | key   | val  | key   | val   #
 * # keys | depth  # off | len | len | off | len | len |   #   #   | buff  | buff | buff  | buff  #
 * #               # 0   | 0   | 0   | 1   | 1   | 1   |...#...#...| key 1 | val 1| key 0 | val 0 #
 * #                 |                 |                           | <--- off ----+-------------> #
 * #                 |                 |                                   ^      | <--- off ---> #
 *                   |                 |                                   |             ^
 *                   |                 +-----------------------------------+             |
 *                   +-------------------------------------------------------------------+
 */
// 叶节点左侧存偏移及两种长度，右侧每条数据按键在前、值在后排列。
class StringKVLeafNodeLayout {
  // 视图借用叶区间的内存，绑定前不能读取块头。
  char *buf = nullptr;
  // 实际叶块长度以字节计，零表示尚未绑定。
  extent_len_t len = 0;

  // 布局按小端计数、深度、叶描述符数组顺序寻址。
  using L = absl::container_internal::Layout<ceph_le32, omap_node_meta_le_t, omap_leaf_key_le_t>;
  // 用一个示例槽确定头部边界，不限制实际键数。
  static constexpr L layout{1, 1, 1}; // = L::Partial(1, 1, 1);
  // 重放可直接执行私有叶操作，避免递归记录。
  friend class delta_leaf_t;

public:
  /// Bytes before the first key: capacity() == len - header_size()
  // 首个叶描述符之前的字节不计入可用容量。
  static constexpr extent_len_t header_size() {
    return layout.template Offset<2>();
  }

  // 用叶节点指针和槽号访问变长键值，迭代器本身不持有数据。
  template <bool is_const>
  class iter_t {
    friend class StringKVLeafNodeLayout;
    // 按模板参数限制通过节点指针可执行的写入。
    using parent_t = typename crimson::common::maybe_const_t<StringKVLeafNodeLayout, is_const>::type;

    // 搬移助手需要访问叶描述符及整段键值的地址边界。
    template <typename iterator, typename const_iterator>
    friend void copy_from_foreign(iterator, const_iterator, const_iterator);
    template <typename iterator>
    friend void copy_from_local(unsigned, iterator, iterator, iterator);

    // 所属叶节点为地址计算提供块首和实际长度。
    parent_t node;
    // 记录逻辑序号，不能用作变长区字节偏移。
    uint16_t index;

    // 构造位置时不解引用，因此可以表示尾后。
    iter_t(
      parent_t parent,
      uint16_t index) : node(parent), index(index) {}

  public:
    // 默认复制和移动只传递叶节点及槽位。
    iter_t(const iter_t &) = default;
    iter_t(iter_t &&) = default;
    iter_t &operator=(const iter_t &) = default;
    iter_t &operator=(iter_t &&) = default;

    // 允许去掉写权限，静态检查阻止反向转换。
    operator iter_t<!is_const>() const {
      static_assert(!is_const);
      return iter_t<!is_const>(node, index);
    }

    // 解引用保留位置对象，由访问器区分键和值。
    iter_t &operator*() { return *this; }
    // 箭头操作直接访问当前槽的读写接口。
    iter_t *operator->() { return this; }

    // 后置递增保存旧位置后再转到下一键。
    iter_t operator++(int) {
      auto ret = *this;
      ++index;
      return ret;
    }

    // 前置递增返回前进后的槽，末槽之后即为尾后。
    iter_t &operator++() {
      ++index;
      return *this;
    }

    // 同一叶内用结束槽减起始槽得到区间条目数，结果为无符号数。
    uint16_t operator-(const iter_t &rhs) const {
      assert(rhs.node == node);
      return index - rhs.index;
    }

    // 按槽数向后定位，不需要逐条跳过变长值。
    iter_t operator+(uint16_t off) const {
      return iter_t(
             node,
             index + off);
    }
    // 向较小槽号移动，调用方须确保不会越过首槽。
    iter_t operator-(uint16_t off) const {
      return iter_t(
             node,
             index - off);
    }

    // 比较同叶内的先后次序，用于限定搬移范围。
    uint16_t operator<(const iter_t &rhs) const {
      assert(rhs.node == node);
      return index < rhs.index;
    }

    // 较大的槽号在描述符区靠后，在键值区却靠低地址。
    uint16_t operator>(const iter_t &rhs) const {
      assert(rhs.node == node);
      return index > rhs.index;
    }

    // 同一叶内槽号一致即可判定为相同位置。
    bool operator==(const iter_t &rhs) const {
      assert(node == rhs.node);
      return rhs.index == index;
    }

    // 遍历时以槽号是否到达同一叶的终点为准。
    bool operator!=(const iter_t &rhs) const {
      assert(node == rhs.node);
      return index != rhs.index;
    }

  private:
    // 将当前小端描述符解为可独立修改的偏移和长度副本。
    omap_leaf_key_t get_node_key() const {
      omap_leaf_key_le_t kint = node->get_node_key_ptr()[index];
      return omap_leaf_key_t(kint);
    }
    // 先定位第几个叶描述符，再按字节计算搬移跨度。
    auto get_node_key_ptr() const {
      return reinterpret_cast<
	typename crimson::common::maybe_const_t<char, is_const>::type>(
	  node->get_node_key_ptr() + index);
    }

    // 累计偏移从叶块尾量到当前键起点，包含本条的值。
    uint32_t get_node_val_offset() const {
      return get_node_key().key_off;
    }
    // 以实际叶长定位块尾，不能套用内部节点的固定块长。
    auto get_node_val_ptr() const {
      auto tail = node->buf + node->len;
      // 尾后无描述符，返回块尾哨兵供位置计算使用。
      if (*this == node->iter_end())
        return tail;
      else {
        return tail - get_node_val_offset();
      }
    }

    // 用前一条的起点界定当前键值的右端，首条右端偏移为零。
    int get_right_offset_end() const {
      if (index == 0)
        return 0;
      else
        return (*this - 1)->get_node_val_offset();
    }
    // 即便传入尾后，也可从前缀长度求出变长区的低地址边界。
    auto get_right_ptr_end() const {
      return node->buf + node->len - get_right_offset_end();
    }

    // 整段键值移动时只需改变累计偏移，键长和值长保持原样。
    void update_offset(int offset) {
      auto key = get_node_key();
      assert(offset + key.key_off >= 0);
      key.key_off += offset;
      // 把修正后的偏移连同原长度写回描述符。
      set_node_key(key);
    }

    // 可写迭代器将主机序字段转为小端并覆盖当前叶槽。
    void set_node_key(omap_leaf_key_t _lb) const {
      static_assert(!is_const);
      omap_leaf_key_le_t lb;
      lb = _lb;
      node->get_node_key_ptr()[index] = lb;
    }

    // 把分散的值片段紧接在键后写入同一段连续空间。
    void set_node_val(const std::string &key, const ceph::bufferlist &val) {
      static_assert(!is_const);
      auto node_key = get_node_key();
      // 两种长度必须分别匹配描述符，否则后续读值会从错误的边界开始。
      assert(key.size() == node_key.key_len);
      assert(val.length() == node_key.val_len);
      // 先把键写到累计偏移指向的低地址端。
      ::memcpy(get_node_val_ptr(), key.data(), key.size());
      auto bliter = val.begin();
      // 从列表开头复制指定字节数，目标地址跳过完整键。
      bliter.copy(node_key.val_len, get_node_val_ptr() + node_key.key_len);
    }

  public:
    // 对外提供槽号，供分裂或在可写副本上重新定位。
    uint16_t get_offset() const {
      return index;
    }

    // 只复制变长段的键前缀，不把随后的值纳入比较。
    std::string get_key() const {
      return std::string(
	get_node_val_ptr(),
	get_node_key().key_len);
    }

    // 跳过键后按值长构造字符串，保留其中的零字节。
    std::string get_str_val() const {
      auto node_key = get_node_key();
      return std::string(
	get_node_val_ptr() + node_key.key_len,
	get_node_key().val_len);
    }

    // 将当前值作为缓冲列表返回给键值读取路径。
    ceph::bufferlist get_val() const {
      auto node_key = get_node_key();
      ceph::bufferlist bl;
      // 从键末端开始按值长构造缓冲片段，排除相邻条目的数据。
      ceph::bufferptr bptr(
	get_node_val_ptr() + node_key.key_len,
	get_node_key().val_len);
      // 列表持有该片段，局部缓冲对象离开作用域后仍可读值。
      bl.append(bptr);
      return bl;
    }
  };
  // 只读迭代器供查找和拆分源区间使用。
  using const_iterator = iter_t<true>;
  // 可写迭代器用于开槽、压缩和改写偏移。
  using iterator = iter_t<false>;

public:
  // 将新键值写入已选好的可写叶节点。
  void journal_leaf_insert(
    const_iterator _iter,
    const std::string &key,
    const ceph::bufferlist &val,
    delta_leaf_buffer_t *recorder) {
    // 在当前布局上重建插入位置，沿用查找得到的槽号。
    auto iter = iterator(this, _iter.index);
    // 需要记录增量时，先保留重放插入所需的完整键值。
    if (recorder) {
      recorder->insert(
        key,
        val);
    }
    // 即使没有记录器，也要让后续操作看到新条目。
    leaf_insert(iter, key, val);
  }

  // 覆盖已有键时，记录顺序与内存中的先删后插一致。
  void journal_leaf_update(
    const_iterator _iter,
    const std::string &key,
    const ceph::bufferlist &val,
    delta_leaf_buffer_t *recorder) {
    auto iter = iterator(this, _iter.index);
    // 只有提供记录器时才为这次覆盖追加两条增量。
    if (recorder) {
      // 先按原槽中的键记删除，确保重放插入前已腾出旧空间。
      recorder->remove(iter->get_key());
      // 随后记录新值，重放时由插入路径重算变长布局。
      recorder->insert(key, val);
    }
    // 在同一槽位完成替换，值长允许变化。
    leaf_update(iter, key, val);
  }

  // 按已命中的槽删除一个键值对。
  void journal_leaf_remove(
    const_iterator _iter,
    delta_leaf_buffer_t *recorder) {
    auto iter = iterator(this, _iter.index);
    // 有记录器时先取走键，压缩后该位置可能属于后继。
    if (recorder) {
      recorder->remove(iter->get_key());
    }
    // 更新节点内容后，树层再检查是否需要合并。
    leaf_remove(iter);
  }
  // 删除本叶内左闭右开的非空区间，跨叶推进由调用方负责。
  void journal_leaf_remove_range(
    const_iterator _fiter,
    const_iterator _liter,
    delta_leaf_buffer_t *recorder) {
    // 上层已过滤起点越界和两端重合的请求。
    assert(_fiter != iter_end());
    assert(_fiter != _liter);
    // 在可写节点上复用两端槽号，右端允许为尾后。
    auto fiter = iterator(this, _fiter.index);
    auto liter = iterator(this, _liter.index);
    // 需要增量时必须在移动任何字节之前读完所有待删键。
    if (recorder) {
      // 按原键序逐个记录删除，重放无需知道原区间下标。
      for(auto iter = fiter; iter != liter; iter++) {
        recorder->remove(iter->get_key());
      }
    }
    // 内存中只压缩一次，空闲区清零与逐键重放保持一致。
    leaf_remove_range(fiter, liter);
  }

  // 叶布局先以未绑定状态构造，等待所属区间提供内存。
  StringKVLeafNodeLayout() : buf(nullptr) {}

  // 一次性绑定非空缓冲区及其正字节长度。
  void set_layout_buf(char *_buf, extent_len_t _len) {
    assert(_len > 0);
    assert(buf == nullptr);
    assert(_buf != nullptr);
    buf = _buf;
    // 随后的容量和反向偏移计算共用这一长度。
    len = _len;
  }

  // 只读扫描从最小键开始，空叶时起点等于终点。
  const_iterator iter_begin() const {
    return const_iterator(
      this,
      0);
  }

  // 取当前计数作为只读区间排除的右端。
  const_iterator iter_end() const {
    return const_iterator(
      this,
      get_size());
  }

  // 可写首槽可用于在最小键之前插入。
  iterator iter_begin() {
    return iterator(
      this,
      0);
  }

  // 可写尾后位置用作追加点，不能直接读取键值。
  iterator iter_end() {
    return iterator(
      this,
      get_size());
  }

  // 从分界下标构造只读位置，不按键重新搜索。
  const_iterator iter_idx(uint16_t off) const {
    return const_iterator(
      this,
      off);
  }

  // 在有序叶槽中二分查找首个大于等于目标的键。
  const_iterator string_lower_bound(std::string_view str) const {
    auto it = std::lower_bound(boost::make_counting_iterator<uint16_t>(0),
                               boost::make_counting_iterator<uint16_t>(get_size()),
                               str,
                               [this](uint16_t i, std::string_view str) {
                                 // 只读取探测槽的键，比较不依赖值内容。
                                 const_iterator iter(this, i);
                                 return iter->get_key() < str;
                               });
    // 全部键都小于目标时，计数迭代器给出尾后槽号。
    return const_iterator(this, *it);
  }

  // 用只读查找确定可写插入点，避免两种路径采用不同键序。
  iterator string_lower_bound(std::string_view str) {
    const auto &tref = *this;
    return iterator(this, tref.string_lower_bound(str).index);
  }

  // 查找首个严格大于目标的键，适合跳过已经返回的起始键。
  const_iterator string_upper_bound(std::string_view str) const {
    auto it = std::upper_bound(boost::make_counting_iterator<uint16_t>(0),
                               boost::make_counting_iterator<uint16_t>(get_size()),
                               str,
                               [this](std::string_view str, uint16_t i) {
                                 const_iterator iter(this, i);
                                 // 探测键与目标相等时继续向右搜索。
                                 return str < iter->get_key();
                               });
    return const_iterator(this, *it);
  }

  // 将严格上界转换为当前叶上的可写位置。
  iterator string_upper_bound(std::string_view str) {
    const auto &tref = *this;
    return iterator(this, tref.string_upper_bound(str).index);
  }

  // 精确查找必须在下界位置再次确认键相等。
  const_iterator find_string_key(std::string_view str) const {
    auto it = string_lower_bound(str);
    // 下界为尾后或指向更大键时统一报告未命中。
    return (it != iter_end() && it.get_key() == str) ? it : iter_end();
  }

  // 可写查询保留尾后哨兵，供调用方区分插入和替换。
  iterator find_string_key(std::string_view str) {
    const auto &tref = *this;
    return iterator(this, tref.find_string_key(str).index);
  }

  // 按键和值合计字节选择叶分界，不将描述符计入取半基数。
  const_iterator get_split_pivot() const {
    // 非空叶的末槽偏移等于全部变长数据的长度。
    uint32_t total_size = omap_leaf_key_t(get_node_key_ptr()[get_size()-1]).key_off;
    uint32_t pivot_size = total_size / 2;
    uint32_t size = 0;
    // 依键序扫描描述符，每轮将本条键长和值长一起累加。
    for (auto ite = iter_begin(); ite < iter_end(); ite++) {
      auto node_key = ite->get_node_key();
      size += node_key.key_len + node_key.val_len;
      // 第一次达到半数的条目归右叶，即使单个大值就跨过阈值也不拆开它。
      if (size >= pivot_size){
        return ite;
      }
    }
    // 找不到分界时返回尾后，由分裂调用处断言检查。
    return iter_end();
  }

  // 块首小端计数给出有效键值对数量。
  uint32_t get_size() const {
    ceph_le32 &size = *layout.template Pointer<0>(buf);
    return uint32_t(size);
  }

  /**
   * set_size
   *
   * Set size representation to match size
   */
  // 将条目数按小端格式写回，用它重新界定尾后位置。
  void set_size(uint32_t size) {
    ceph_le32 s;
    s = size;
    *layout.template Pointer<0>(buf) = s;
  }

  /**
   * get_meta/set_meta
   *
   * Enables stashing a templated type within the layout.
   * Cannot be modified after initial write as it is not represented
   * in delta_t
   */
  // 读取叶节点深度，供树层判断当前叶是否也是根。
  omap_node_meta_t get_meta() const {
    omap_node_meta_le_t &metaint = *layout.template Pointer<1>(buf);
    return omap_node_meta_t(metaint);
  }
  // 在新叶上初始化深度，键值增量不包含此字段。
  void set_meta(const omap_node_meta_t &meta) {
    *layout.template Pointer<1>(buf) = omap_node_meta_le_t(meta);
  }

  // 汇总叶描述符和键值的字节占用，排除固定头部。
  uint32_t used_space() const {
    uint32_t count = get_size();
    // 非空叶只需读取末槽偏移就能得到全部键值的总长度。
    if (count) {
      omap_leaf_key_t last_key = omap_leaf_key_t(get_node_key_ptr()[count-1]);
      return last_key.key_off + count * sizeof(omap_leaf_key_le_t);
    } else {
      // 空叶没有末槽，固定头部已从容量中扣除。
      return 0;
    }
  }

  // 左右两区之间剩余的字节可供下次插入。
  uint32_t free_space() const {
    return capacity() - used_space();
  }

  // 从叶块总字节数中扣除头部和首槽之前的对齐填充。
  uint32_t capacity() const {
    return len
      - (reinterpret_cast<char*>(layout.template Pointer<2>(buf))
      - reinterpret_cast<char*>(layout.template Pointer<0>(buf)));
  }

  // 调用方取得的是含头部的整块字节长度，要求已完成绑定。
  auto get_len() const {
    assert(len > 0);
    return len;
  }

  // 按新增一整条计算空间，调用方在查重前也会执行此检查。
  bool is_overflow(size_t ksize, size_t vsize) const {
    return free_space() < (sizeof(omap_leaf_key_le_t) + ksize + vsize);
  }

  // 若另一叶的描述符和键值总量放不下，则不能直接合并。
  bool is_overflow(const StringKVLeafNodeLayout &rhs) const {
    return free_space() < rhs.used_space();
  }

  // 空闲字节严格超过容量的一半时才报告需要检查合并。
  bool below_min() const {
    return free_space() > (capacity() / 2);
  }

  // 按有序键值内容判断相等，忽略块长、深度和未用字节。
  bool operator==(const StringKVLeafNodeLayout &rhs) const {
    // 计数不一致时无需读取变长数据。
    if (get_size() != rhs.get_size()) {
      return false;
    }

    auto iter = iter_begin();
    auto iter2 = rhs.iter_begin();
    // 逐槽同步前进，键不同便短路，键相同才比较完整值。
    while (iter != iter_end()) {
      if(iter->get_key() != iter2->get_key() ||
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
  // 将原叶分到两个新叶中，并把右叶最小键交给父层。
  std::string split_into(
    StringKVLeafNodeLayout &left,
    StringKVLeafNodeLayout &right) const {
    // 分界必须是有效键值对，不能用尾后充当路由键。
    auto piviter = get_split_pivot();
    assert (piviter != iter_end());

    // 分界之前的条目写入左叶，按槽距登记数量。
    copy_from_foreign(left.iter_begin(), iter_begin(), piviter);
    left.set_size(piviter - iter_begin());

    // 分界及其后缀写入右叶，重新计算相对右叶块尾的偏移。
    copy_from_foreign(right.iter_begin(), piviter, iter_end());
    right.set_size(iter_end() - piviter);

    // 分裂只改变本层节点数，两片叶继承相同深度。
    auto [lmeta, rmeta] = get_meta().split_into();
    left.set_meta(lmeta);
    right.set_meta(rmeta);

    // 返回分界键的副本，实际键值仍在右叶中。
    return piviter->get_key();
  }

  /**
   * merge_from
   *
   * Takes two nodes and copies their contents into *this.
   *
   * precondition: left.size() + right.size() < CAPACITY
   */
  // 把能放入单个空叶的相邻两段键值合并，源叶保持不变。
  void merge_from(
    const StringKVLeafNodeLayout &left,
    const StringKVLeafNodeLayout &right)
  {
    // 先复制低键段，目标从空叶的尾后位置开始。
    copy_from_foreign(
      iter_end(),
      left.iter_begin(),
      left.iter_end());
    // 先登记左段槽数，下一段才能找到正确的追加位置。
    set_size(left.get_size());
    // 高键段接在低键段之后，累计偏移增加左段的键值总长。
    copy_from_foreign(
      iter_end(),
      right.iter_begin(),
      right.iter_end());
    // 两段都已复制，更新合并后的总条目数。
    set_size(left.get_size() + right.get_size());
    // 只允许同深度叶合并，目标继承该深度。
    set_meta(omap_node_meta_t::merge_from(left.get_meta(), right.get_meta()));
  }

  // 在两片非空叶的有序拼接结果中寻找新右叶首槽。
  static std::optional<uint32_t> get_balance_pivot_idx(
    const StringKVLeafNodeLayout &left,
    const StringKVLeafNodeLayout &right)
  {
    // 以两侧末槽的累计偏移计算变长字节总量，忽略定长槽开销。
    uint32_t left_size = omap_leaf_key_t(
      left.get_node_key_ptr()[left.get_size()-1]).key_off;
    uint32_t right_size = omap_leaf_key_t(
      right.get_node_key_ptr()[right.get_size()-1]).key_off;
    uint32_t total = left_size + right_size;
    uint32_t pivot_size = total / 2;
    uint32_t pivot_idx = 0;
    // 半数落在左叶内部时，选出的左叶后缀将迁入右叶。
    if (pivot_size < left_size) {
      uint32_t size = 0;
      // 从左叶首槽开始逐条累计键值字节。
      for (auto ite = left.iter_begin(); ite < left.iter_end(); ite++) {
        auto node_key = ite->get_node_key();
        size += node_key.key_len + node_key.val_len;
        // 首次达标即停止，当前左叶下标可直接作为全局下标。
        if (size >= pivot_size){
          pivot_idx = ite.get_offset();
          break;
        }
      }
    } else {
      // 否则先扣除整个左叶，剩余差额由右叶提供。
      uint32_t more_size = pivot_size - left_size;
      uint32_t size = 0;
      // 从右叶头部累计，差额为零时第一个槽就满足条件。
      for (auto ite = right.iter_begin(); ite < right.iter_end(); ite++) {
        auto node_key = ite->get_node_key();
        size += node_key.key_len + node_key.val_len;
        // 达标时加上左叶条目数，把局部槽号换算成全局槽号。
        if (size >= more_size){
          pivot_idx = ite.get_offset() + left.get_size();
          break;
        }
      }
    }
    // 若分界仍是原右叶首槽，返回空值让上层跳过替换。
    return pivot_idx == left.get_size()
      ? std::nullopt
      : std::make_optional<uint32_t>(pivot_idx);
  }

  /**
   * balance_into_new_nodes
   *
   * Takes the contents of left and right and copies them into
   * replacement_left and replacement_right such that
   * the size of replacement_left side just >= 1/2 of the total size (left + right).
   */
  // 按全局分界把完整键值对分派到两个替换叶。
  static std::string balance_into_new_nodes(
    const StringKVLeafNodeLayout &left,
    const StringKVLeafNodeLayout &right,
    uint32_t pivot_idx,
    StringKVLeafNodeLayout &replacement_left,
    StringKVLeafNodeLayout &replacement_right)
  {
    // 沿用选点时的键值字节总量，确定由哪一侧向另一侧搬移。
    uint32_t left_size = omap_leaf_key_t(left.get_node_key_ptr()[left.get_size()-1]).key_off;
    uint32_t right_size = omap_leaf_key_t(right.get_node_key_ptr()[right.get_size()-1]).key_off;
    uint32_t total = left_size + right_size;
    uint32_t pivot_size = total / 2;

    // 分界在右叶时先扣除左叶槽数，取得将要上交的实际键。
    auto replacement_pivot = pivot_idx >= left.get_size() ?
      right.iter_idx(pivot_idx - left.get_size())->get_key() :
      left.iter_idx(pivot_idx)->get_key();

    // 分界位于左叶内部时，先把左侧前缀写到新左叶。
    if (pivot_size < left_size) {
      copy_from_foreign(
        replacement_left.iter_end(),
        left.iter_begin(),
        left.iter_idx(pivot_idx));
      // 前缀槽数就是新左叶条目数。
      replacement_left.set_size(pivot_idx);

      // 原左叶从分界起的后缀构成新右叶的低键段。
      copy_from_foreign(
        replacement_right.iter_end(),
        left.iter_idx(pivot_idx),
        left.iter_end());
      // 登记这段的长度，后续追加才能引用正确的前驱偏移。
      replacement_right.set_size(left.get_size() - pivot_idx);

      // 将原右叶整体追加到已经迁入的低键段之后。
      copy_from_foreign(
        replacement_right.iter_end(),
        right.iter_begin(),
        right.iter_end());
      // 新右叶条目数包含迁入后缀及原右叶全部条目。
      replacement_right.set_size(right.get_size() + left.get_size() - pivot_idx);
    } else {
      // 分界位于右叶时，先保留原左叶全部键值。
      copy_from_foreign(
        replacement_left.iter_end(),
        left.iter_begin(),
        left.iter_end());
      // 更新尾后位置，为接收右叶前缀做准备。
      replacement_left.set_size(left.get_size());

      // 将右叶中严格位于分界之前的条目追加给新左叶。
      copy_from_foreign(
        replacement_left.iter_end(),
        right.iter_begin(),
        right.iter_idx(pivot_idx - left.get_size()));
      // 两段的条目总数恰好等于全局分界下标。
      replacement_left.set_size(pivot_idx);

      // 分界键及其后的条目仍留在右侧，按新块尾重算偏移。
      copy_from_foreign(
        replacement_right.iter_end(),
        right.iter_idx(pivot_idx - left.get_size()),
        right.iter_end());
      // 剩余槽数由原总数扣去新左叶条目数得到。
      replacement_right.set_size(right.get_size() + left.get_size() - pivot_idx);
    }

    // 先确认两个源叶同层，再初始化两个新叶的深度。
    auto [lmeta, rmeta] = omap_node_meta_t::rebalance(
      left.get_meta(), right.get_meta());
    replacement_left.set_meta(lmeta);
    replacement_right.set_meta(rmeta);
    // 父层用新右叶首键更新子树的路由边界。
    return replacement_pivot;
  }

private:
  // 插入一条已通过容量检查且尚不存在的键值对。
  void leaf_insert(
    iterator iter,
    const std::string &key,
    const bufferlist &val) {
    // 若有前驱，必须严格小于新键，不能覆盖前驱。
    if (iter != iter_begin()) {
      assert((iter - 1)->get_key() < key);
    }
    // 若插入点不是尾后，原槽的键必须严格更大。
    if (iter != iter_end()) {
      assert(iter->get_key() > key);
    }
    // 新槽和变长数据都要能放入当前叶，分裂由调用方完成。
    assert(!is_overflow(key.size(), val.length()));
    omap_leaf_key_t node_key;
    // 首条键值贴着块尾，起点偏移等于键长和值长之和。
    if (iter == iter_begin()) {
      node_key.key_off = key.size() + val.length();
      // 分别保存两种长度，读取时据此切开连续数据。
      node_key.key_len = key.size();
      node_key.val_len = val.length();
    } else {
      // 非首条从前驱起点向低地址再退本条所占字节数。
      node_key.key_off = (iter - 1)->get_node_key().key_off +
	(key.size() + val.length());
      node_key.key_len = key.size();
      node_key.val_len = val.length();
    }
    // 空叶和尾部追加都没有后缀，其余位置要同时腾出槽和键值空间。
    if (get_size() != 0 && iter != iter_end())
      copy_from_local(node_key.key_len + node_key.val_len, iter + 1, iter, iter_end());

    // 先写新描述符，使偏移和两段长度可供填充时读取。
    iter->set_node_key(node_key);
    // 追加时必须先扩展有效范围，否则取数据地址会命中尾后哨兵。
    set_size(get_size() + 1);
    // 从新偏移指向的位置开始，先写键再写值。
    iter->set_node_val(key, val);
  }

  // 用删除和原位重插处理值长变化，要求新键仍适合这个有序位置。
  void leaf_update(
    iterator iter,
    const std::string &key,
    const ceph::bufferlist &val) {
    // 只能替换已存在的条目，未命中应走插入路径。
    assert(iter != iter_end());
    // 先释放旧条目占用，压缩后原槽号正好是重插位置。
    leaf_remove(iter);
    // 此处只断言腾出的空间足够，不能在失败时回滚刚才的删除。
    assert(!is_overflow(key.size(), val.length()));
    // 重插会按新值长度重算当前槽及后缀偏移。
    leaf_insert(iter, key, val);
  }

  // 删除单项并把其后的描述符和键值移回空位。
  void leaf_remove(iterator iter) {
    assert(iter != iter_end());

    // 先保存旧长度，搬移会覆盖当前描述符。
    omap_leaf_key_t key = iter->get_node_key();
    // 删除末项也调用搬移助手，让空后缀路径清零旧键值和槽。
    copy_from_local(key.key_len + key.val_len, iter, iter + 1, iter_end());

    // 搬移使用原尾后边界，完成后才能缩减计数。
    set_size(get_size() - 1);
  }
  // 一次压缩整个非空删除区间，保留右端及其后的键值。
  void leaf_remove_range(iterator fiter, iterator liter) {
    assert(fiter != iter_end());

    // 两端前缀边界的地址差就是被删键值的总字节数。
    auto adjust_len = fiter->get_right_ptr_end() - liter->get_right_ptr_end();
    // 从排除的右端开始把后缀移到起点，同时清空腾出的两段空间。
    copy_from_local(adjust_len, fiter, liter, iter_end());


    // 计数扣除的是槽号差，不能用上面的字节差代替。
    set_size(get_size() - (liter - fiter));
  }
  /**
   * get_key_ptr
   *
   * Get pointer to start of key array
   */
  // 按当前叶条目数构造布局，取得可写描述符数组首址。
  omap_leaf_key_le_t *get_node_key_ptr() {
    return L::Partial(1, 1, get_size()).template Pointer<2>(buf);
  }
  // 读取时采用相同布局，只暴露常量描述符指针。
  const omap_leaf_key_le_t *get_node_key_ptr() const {
    return L::Partial(1, 1, get_size()).template Pointer<2>(buf);
  }

};

// 恢复内部路由时按键重找位置，直接应用操作而不生成下一批增量。
inline void delta_inner_t::replay(StringKVInnerNodeLayout &l) {
  switch (op) {
    // 新路由按当前键序插入，记录中的块偏移指向子节点。
    case op_t::INSERT: {
      l.inner_insert(l.string_lower_bound(key), key, block_offset);
      break;
    }
    // 改指向要求原下界存在，不能把相邻子树误当成目标。
    case op_t::UPDATE: {
      auto iter = l.find_string_key(key);
      assert(iter != l.iter_end());
      // 命中后仅改写定长地址。
      l.inner_update(iter, block_offset);
      break;
    }
    // 删除按键精确定位，不使用记录里的空块偏移。
    case op_t::REMOVE: {
      auto iter = l.find_string_key(key);
      // 前序状态必须包含该键，重复删除会违反重放前提。
      assert(iter != l.iter_end());
      // 在恢复中的路由表上移除该槽，不再触发区间回收。
      l.inner_remove(iter);
      break;
    }
    // 未识别的内部节点操作码进入断言分支，没有本地重试流程。
    default:
      assert(0 == "Impossible");
  }
}

// 在前序记录形成的叶布局上逐键重放，不能复用原始槽号。
inline void delta_leaf_t::replay(StringKVLeafNodeLayout &l) {
  switch (op) {
    // 根据当前下界重插完整键值，重新生成描述符及累计偏移。
    case op_t::INSERT: {
      l.leaf_insert(l.string_lower_bound(key), key, val);
      break;
    }
    // 单条更新记录也能解码执行，常规覆盖写则依次走删除和插入分支。
    case op_t::UPDATE: {
      auto iter = l.find_string_key(key);
      // 更新要求键已存在，缺失时断言失败。
      assert(iter != l.iter_end());
      // 按新值长度执行与正常覆盖相同的删除和重插。
      l.leaf_update(iter, key, val);
      break;
    }
    // 范围删除拆出的每条记录都在上一次压缩后的叶中重新查键。
    case op_t::REMOVE: {
      auto iter = l.find_string_key(key);
      // 删除要求命中，重放同一删除操作不保证幂等。
      assert(iter != l.iter_end());
      // 单项压缩会清空旧空间，使最终字节内容与批量删除一致。
      l.leaf_remove(iter);
      break;
    }
    // 未知叶操作码由断言报告，布局层不提供修复分支。
    default:
      assert(0 == "Impossible");
  }
}

}
