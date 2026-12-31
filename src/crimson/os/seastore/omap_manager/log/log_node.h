// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab
#pragma once

#include <string>
#include <string_view>
#include <vector>

#include "include/denc.h"
#include "crimson/os/seastore/seastore_types.h"
#include "crimson/os/seastore/transaction_manager.h"
#include "crimson/os/seastore/logging.h"
#include "crimson/os/seastore/omap_manager.h"
#include "crimson/os/seastore/onode.h"
#include <seastar/core/future.hh>
#include <seastar/core/coroutine.hh>
#include "crimson/common/errorator.h"
#include "crimson/common/coroutine.h"
#include "log_manager.h"

namespace crimson::os::seastore::log_manager{

// 重放只依赖节点的字节布局，无需重新发起 OMAP 请求。
struct LogKVNodeLayout;
// 描述一次已有节点的修改，操作码决定哪些载荷字段有效。
struct delta_t {
  // 同一节点的操作按发生顺序编码，重放时依次解释。
  enum class op_t : uint_fast8_t {
    // 在末项之后写入普通键值。
    APPEND,
    // 用完整删除位图替换旧图。
    REMOVE,
    // 改写同一链上指向较旧节点的地址。
    ADD_PREV,
    // 改写主链头保存的 dup 链入口。
    ADD_DUP_ADDR,
    // 清空节点头，后续操作可重新设置链接。
    INIT,
    // 从现有末项起点覆盖，不增加槽位。
    OVERWRITE
  } op;
  // 追加与覆盖携带键内容，改链和删除不依赖键名。
  std::string key;
  // 追加和覆盖保存值字节，删除保存编码后的位图。
  ceph::bufferlist val;
  // 根据操作码复用为同链前驱或 dup 头的逻辑地址。
  laddr_t prev;

  // 以版本一的固定字段顺序编解码，未使用的字段也占编码位置。
  DENC(delta_t, v, p) {
    DENC_START(1, 1, p);
    denc(v.op, p);
    denc(v.key, p);
    denc(v.val, p);
    denc(v.prev, p);
    DENC_FINISH(p);
  }

  // 直接应用到目标布局，避免把恢复动作再次记入增量。
  void replay(LogKVNodeLayout &l);
};

// 汇集一个节点在本事务中的变更，交给缓存构造提交记录。
class delta_buffer_t {
  // 顺序影响结果，例如重置必须先于恢复前驱地址。
  std::vector<delta_t> buffer;
public:
  // 写时复制前和普通提交准备时据此检查有无遗留操作。
  bool empty() const {
    return buffer.empty();
  }
  // 保留普通条目的键值，重放时根据当时的尾项计算插入位置。
  void insert_append(
    const std::string &key,
    const ceph::bufferlist &val) {
    buffer.push_back(
      delta_t{
        delta_t::op_t::APPEND,
        key,
        val
      });
  }
  // 把新前驱放入地址字段，键和值留空。
  void insert_prev_addr(
      const laddr_t l) {
    buffer.push_back(
      delta_t{
	delta_t::op_t::ADD_PREV,
	std::string(),
	bufferlist(),
	l
      });
  }

  // 用专用操作码记录 dup 链换头，避免误改主链前驱。
  void insert_dup_head_addr(
      const laddr_t l) {
    buffer.push_back(
      delta_t{
	delta_t::op_t::ADD_DUP_ADDR,
	std::string(),
	bufferlist(),
	l
      });
  }

  // 重置无需携带原内容，布局初始化会清除计数和链接。
  void insert_init() {
    buffer.push_back(
      delta_t{
	delta_t::op_t::INIT,
	std::string(),
	bufferlist(),
	L_ADDR_NULL
      });
  }

  // 保存的是编码位图，重放无需重新定位被删键。
  void insert_remove(bufferlist bl) {
    buffer.push_back(
      delta_t{
	delta_t::op_t::REMOVE,
	std::string(),
	bl,
	L_ADDR_NULL
      });
  }

  // 从第一项开始重放，后一个操作看到前一个操作留下的布局。
  void replay(LogKVNodeLayout &node) {
    for (auto &i: buffer) {
      // 逐条复用布局原语，保持与写入时相同的偏移变化。
      i.replay(node);
    }
  }

  // 保留替换末项的键值，恢复后物理条目数保持不变。
  void insert_overwrite(
    const std::string &key,
    const ceph::bufferlist &val) {
    buffer.push_back(
      delta_t{
        delta_t::op_t::OVERWRITE,
        key,
        val
      });
  }

  // 缓存取走编码结果后释放已记录的操作。
  void clear() {
    buffer.clear();
  }

  // 整个向量一起编解码，保留同一节点内的操作顺序。
  DENC(delta_buffer_t, v, p) {
    DENC_START(1, 1, p);
    denc(v.buffer, p);
    DENC_FINISH(p);
  }

};
}
WRITE_CLASS_DENC(crimson::os::seastore::log_manager::delta_t)
WRITE_CLASS_DENC(crimson::os::seastore::log_manager::delta_buffer_t)

namespace crimson::os::seastore::log_manager{

// 每个日志节点固定为 16384 字节，包含节点头和变长条目区。
constexpr uint32_t LOG_NODE_BLOCK_SIZE = 16384;

// 空串用作装入节点时的范围起点。
const std::string BEGIN_KEY = "";
// 以 64 个全一字节构造装入范围的上界哨兵。
const std::string END_KEY(64, (char)(-1));

// 向需要分配或读取整块的调用者提供统一字节数。
inline constexpr uint32_t get_log_node_block_size() {
  return crimson::os::seastore::log_manager::LOG_NODE_BLOCK_SIZE;
}

// 缓存以逻辑子节点管理一块日志数据。
struct LogNode;
// 持有节点版本的引用也维持其布局缓冲区的生命期。
using LogNodeRef = TCachedExtentRef<LogNode>;

// 主机字节序的条目头，长度按字节计，键和值紧随头部。
struct log_key_t {
  // 键长度决定值在条目内的起点。
  uint16_t key_len = 0;
  // 分片条目只记录本片字节数。
  uint16_t val_len = 0;
  // 零表示普通条目，跨块值从一开始编号。
  uint16_t chunk_idx = 0;

  // 默认头不包含键值也不表示分片。
  log_key_t() = default;
  // 普通写入省略序号，分片写入显式传入序号。
  log_key_t(uint16_t k_len, uint16_t v_len, uint16_t c_idx = 0)
  : key_len(k_len), val_len(v_len), chunk_idx(c_idx) {}

  // 独立编码条目头时依次保存两段长度和分片序号。
  DENC(log_key_t, v, p) {
    DENC_START(1, 1, p);
    denc(v.key_len, p);
    denc(v.val_len, p);
    denc(v.chunk_idx, p);
    DENC_FINISH(p);
  }
};

// 节点内直接存放三个小端字段，迭代时按此头部计算步长。
struct log_key_le_t {
  // 键所占字节数，不含终止符。
  ceph_le16 key_len{0};
  // 本条值或分片所占字节数。
  ceph_le16 val_len{0};
  // 分片编号与长度一起持久化，便于恢复拼接顺序。
  ceph_le16 chunk_idx{0};

  // 空头的三个字段均为零。
  log_key_le_t() = default;
  // 同一磁盘布局之间复制无需转换字节序。
  log_key_le_t(const log_key_le_t &) = default;
  // 从内存条目头生成可写入节点的小端表示。
  explicit log_key_le_t(const log_key_t &key)
    : key_len(key.key_len),
      val_len(key.val_len),
      chunk_idx(key.chunk_idx) {}

  // 写入新条目或覆盖末项时同步替换三个字段。
  log_key_le_t& operator=(log_key_t key) {
    key_len = key.key_len;
    val_len = key.val_len;
    chunk_idx = key.chunk_idx;
    return *this;
  }


  // 读取时转为主机整数，再参与偏移和分片判断。
  operator log_key_t() const {
    return log_key_t{uint16_t(key_len),
      uint16_t(val_len), uint16_t(chunk_idx)};
  }
};

// LogNode assumes that 4KiB of LogNode can contain up to 32 entries.
// This is because each pg_log_entry has about 256 bytes, including key and value.
// To cover such range, as a result, bitmap is introduced with uint64_t array. 
// Note that other small entries (e.g., _epoch, _biginfo, can_rollback_info) 
// are not updated frequently.
// 按每 4 KiB 预留 32 位并向上取整为 64 位字，当前共两个字。
constexpr uint32_t BITMAP_ARRAY_SIZE = ((LOG_NODE_BLOCK_SIZE / 4096) * 32 + 63) / 64;

// 删除按物理条目序号记位，置位后条目仍占用原来的字节。
struct d_bitmap_t {
  // 初始所有位为零，最低位对应第一项。
  uint64_t bitmap[BITMAP_ARRAY_SIZE] = {0};
  // 用字宽拆分条目下标，避免跨字移位。
  static constexpr size_t BITS_PER_WORD = 64;
  // 当前节点最多有 128 个可标记槽位，已删槽位也计数。
  static constexpr size_t MAX_ENTRY = BITS_PER_WORD * BITMAP_ARRAY_SIZE;

  // 新位图沿用数组的全零初值。
  d_bitmap_t() = default;
  // 在已有删除标记上叠加一个从零起算的槽位。
  void set_bitmap(size_t bit) {
    // 商选数组元素，余数选该字内的位。
    const size_t word = bit / BITS_PER_WORD;
    const size_t offset = bit % BITS_PER_WORD;
    // 写位前要求下标在节点预留的位图范围内。
    assert(word < BITMAP_ARRAY_SIZE);
    bitmap[word] |= (1ULL << offset);
  }
  // 删除的起止下标都包含在内，允许两者相同。
  void set_bitmap_range(size_t begin, size_t end) {
    assert(begin <= end);
    // 每个槽位独立置位，重复删除不会翻转回存活状态。
    for (size_t i = begin; i <= end; i++) {
      set_bitmap(i);
    }
  }
  // 查询指定物理槽位是否应从读取结果中跳过。
  bool is_set(size_t bit) {
    const size_t word = bit / BITS_PER_WORD;
    const size_t offset = bit % BITS_PER_WORD;
    // 下标必须落在位图内，未分配位置由扫描范围排除。
    assert(word < BITMAP_ARRAY_SIZE);
    return (bitmap[word] & (1ULL << offset)) != 0;
  }
  // 只要求前 num 位全为一，未用槽位不能阻止节点回收。
  bool is_all_set(uint64_t num) const {
    constexpr uint64_t ALL_SET = std::numeric_limits<uint64_t>::max();
    // 物理条目数不能超过位图可表达的上限。
    assert(num <= BITMAP_ARRAY_SIZE * BITS_PER_WORD);
    // 分开检查完整字和尾部不足一字的部分。
    const size_t full_words = num / BITS_PER_WORD;
    const size_t rem_bits   = num % BITS_PER_WORD;

    // 任一完整字还含零位就仍有存活条目。
    for (size_t i = 0; i < full_words; ++i) {
      if (bitmap[i] != ALL_SET)
	return false;
    }

    // 仅有余位时才访问下一个字，整字边界无需再读。
    if (rem_bits != 0) {
      const uint64_t mask =
	(uint64_t{1} << rem_bits) - 1;
      // 掩掉尚未使用的高位后检查剩余槽位。
      if ((bitmap[full_words] & mask) != mask) {
	return false;
      }
    }
    // 零条目无需检查任何字，也判为可移除。
    return true;
  }
  // 重用空头时清除全部旧标记，避免新写入的条目被隐藏。
  void init() {
    for (uint32_t i = 0; i < BITMAP_ARRAY_SIZE; i++) {
      bitmap[i] = 0;
    }
  }

  // 删除增量按字逐一编码位图，解码时使用相同的数组长度。
  DENC(d_bitmap_t, v, p) {
    DENC_START(1, 1, p);
    for (uint32_t i = 0; i < BITMAP_ARRAY_SIZE; i++) {
      denc(v.bitmap[i], p);
    }
    DENC_FINISH(p);
  }
};

// 节点头内的位图采用固定小端字数组。
struct d_bitmap_le_t {
  // 各字按物理槽位递增排列，首字覆盖下标零到六十三。
  ceph_le64 bitmap[BITMAP_ARRAY_SIZE]{};

  // 默认构造沿用全零数组。
  d_bitmap_le_t() = default;
  // 拷出主机序快照，调用方在快照上合并删除位。
  operator d_bitmap_t() const {
    d_bitmap_t tmp;
    // 逐字转换，保持原有位序和下标对应关系。
    for (uint32_t i = 0; i < BITMAP_ARRAY_SIZE; i++) {
      tmp.bitmap[i] = uint64_t(bitmap[i]);
    }
    return tmp;
  }
  // 将更新后的整张位图转回节点存储格式。
  d_bitmap_le_t& operator=(d_bitmap_t &_bitmap) {
    // 每个字都写回，未改动的标记由输入快照保留。
    for (uint32_t i = 0; i < BITMAP_ARRAY_SIZE; i++) {
      bitmap[i] = _bitmap.bitmap[i];
    }
    return *this;
  }
};

/**
 * LogKVNodeLayout
 *
 *  [ num_keys ][ prev pointer ][ last_pos ][ d_bitmap ][ dup head ]
 *  [ key entry #1 ][ value #1 ] ...
 *
 *  - num_keys:
 *      Total number of key-value pairs stored in this node.
 *
 *  - prev pointer (laddr):
 *      The location of the next older node of the list (logical address).
 *      Set to NULL if this is the tail, the oldest node of the list.
 *
 *  - last_pos:
 *      The offset position where the last key-value data ends in this node.
 *
 *  - d_bitmap:
 *      bitmap to keep track of deleted entries.
 *
 *  - dup head (laddr):
 *      The location of the head, the newest node, of the pg_log_dup_t list.
 *      Only the value in the head of the pg_log_entry_t list is used.
 *
 *  - key entry:
 *      Format: [ key_len ][ val_len ]
 *        - key_len:  Length of the key in bytes.
 *        - val_len:  Length of the value in bytes.
 *  - val entry:
 *  	Format: [ key_buf ][ val_buf ]
 *        - key_buf:  Raw key data.
 *        - val_buf:  Raw value data.
 *
 */

// 在缓存提供的连续内存上解释节点头与变长键值区。
class LogKVNodeLayout {
  // 布局的侵入式引用别名与下方借用缓冲区的指针用途不同。
  using LogKVNodeLayoutRef = boost::intrusive_ptr<LogKVNodeLayout>;
  // 借用当前节点版本的缓冲区，布局自身不释放它。
  char *buf;
  // 整个缓冲区的字节数，绑定前为零。
  extent_len_t len = 0;

  // 按计数、前驱、末项起点、位图、dup 头、首条目头排列。
  using L = absl::container_internal::Layout<ceph_le32, laddr_le_t, ceph_le32, d_bitmap_le_t, laddr_le_t, log_key_le_t>;
  // 每种字段各取一个定位起点，后续变长条目按实际长度推进。
  static constexpr L layout{1, 1, 1, 1, 1, 1};
public:
  // 同一套迭代逻辑同时支持只读扫描和可写定位。
  template <bool is_const>
  class iter_t {
    // 外层布局负责创建迭代器并调用其私有写入原语。
    friend class LogKVNodeLayout;
    // 根据模板参数限制通过父节点指针进行的修改。
    using parent_t = typename crimson::common::maybe_const_t<LogKVNodeLayout, is_const>::type;

    // 借用父布局，迭代器不延长节点生命期。
    parent_t node;
    // 从条目区起点算起的字节偏移，与删除位下标不同。
    uint32_t pos;

    // 由布局传入已计算好的条目边界。
    iter_t(
      parent_t parent,
      uint32_t pos) : node(parent), pos(pos) {}

  public:
    // 复制或移动只传递节点与位置，不复制键值内容。
    iter_t(const iter_t &) = default;
    iter_t(iter_t &&) = default;
    iter_t &operator=(const iter_t &) = default;
    iter_t &operator=(iter_t &&) = default;

    // 只允许从可写位置转为同一位置的只读视图。
    operator iter_t<!is_const>() const {
      static_assert(!is_const);
      return iter_t<!is_const>(node, pos);
    }

    // 解引用返回当前位置的访问接口，无需构造完整键值对。
    iter_t &operator*() { return *this; }
    // 箭头访问同一个游标上的键值读取方法。
    iter_t *operator->() { return this; }

    // 后置递增保留移动前的位置供调用者使用。
    iter_t operator++(int) {
      auto ret = *this;
      // 从当前头中取长度，跨过头、键和值到达下一项。
      auto last = get_node_key();
      // 空布局保持零偏移，非空时按实际条目长度前进。
      auto new_pos = node->get_size() == 0 ? 0 :
	pos + node->get_entry_size(last.key_len, last.val_len);
      pos = new_pos;
      return ret;
    }

    // 前置递增直接返回移动后的游标。
    iter_t &operator++() {
      auto last = get_node_key();
      // 已删条目也占空间，步长不受删除位影响。
      auto new_pos = node->get_size() == 0 ? 0 :
	pos + node->get_entry_size(last.key_len, last.val_len);
      pos = new_pos;
      return *this;
    }

    // 只有同一节点内的字节位置才能比较相等。
    bool operator==(const iter_t &rhs) const {
      assert(node == rhs.node);
      return rhs.pos == pos;
    }

    // 遍历用同一布局的尾后位置判断是否继续。
    bool operator!=(const iter_t &rhs) const {
      assert(node == rhs.node);
      return pos != rhs.pos;
    }

  private:
    // 从当前位置读取小端条目头并转换为主机序。
    log_key_t get_node_key() const {
      log_key_le_t kint = *((log_key_le_t*)get_node_key_ptr());
      return log_key_t(kint);
    }
    // 先定位首条目，再按字节加偏移，避免按头部大小缩放。
    auto get_node_key_ptr() const {
      return reinterpret_cast<
	typename crimson::common::maybe_const_t<char, is_const>::type>(
	  node->get_node_key_ptr()) + pos;
    }

    // 此辅助函数引用 key_off，当前条目头仅定义长度和序号。
    uint32_t get_node_val_offset() const {
      return get_node_key().key_off;
    }
    // 跳过条目头到达键首，实际值还需再跨过键长。
    auto get_node_val_ptr() const {
      return get_node_key_ptr() + sizeof(log_key_t);
    }

    // 仅可写游标可将主机序头部转换后写回当前位置。
    void set_node_key(log_key_t _lb) {
      static_assert(!is_const);
      log_key_le_t lb;
      // 先构造小端字段，再整体写到条目起点。
      lb = _lb;
      *((log_key_le_t*)get_node_key_ptr()) = lb;
    }

    // 按已写入的长度依次铺放键和值，不插入分隔符。
    void set_node_val(const std::string &key, const ceph::bufferlist &val) {
      static_assert(!is_const);
      auto node_key = get_node_key();
      // 两段实际字节数必须与条目头一致，否则下一项位置会错位。
      assert(key.size() == node_key.key_len);
      assert(val.length() == node_key.val_len);
      // 键直接复制，分段的值通过缓冲区迭代器连续写入。
      ::memcpy(get_node_val_ptr(), key.data(), key.size());
      auto bliter = val.begin();
      // 值从键尾开始，拷贝长度只取当前条目记录的字节数。
      bliter.copy(node_key.val_len, get_node_val_ptr() + node_key.key_len);
    }

  public:
    // Valid as long as the node's buffer is alive. Prefer this over get_key()
    // on scan paths: get_key() heap-allocates for every entry it touches.
    // 按键长借用节点中的字节，覆盖或释放节点后不可继续使用。
    std::string_view get_key_view() const {
      return std::string_view(
	get_node_val_ptr(),
	get_node_key().key_len);
    }

    // 需要脱离节点保存键名时构造独立字符串。
    std::string get_key() const {
      return std::string(get_key_view());
    }

    // 从键尾起复制本条目的值，跨块时只返回当前片。
    ceph::bufferlist get_val() const {
      auto node_key = get_node_key();
      ceph::bufferlist bl;
      // 显式长度允许值包含零字节。
      bl.append(get_node_val_ptr() + node_key.key_len,
	node_key.val_len);
      return bl;
    }

    // 此路径通过 bufferptr 构造值，该指针加长度的构造函数仍复制数据。
    ceph::bufferlist get_val_shallow() const {
      auto node_key = get_node_key();
      ceph::bufferlist bl;
      ceph::bufferptr bptr(
	get_node_val_ptr() + node_key.key_len,
	node_key.val_len);
      // 将已有缓冲区接入返回列表，避免再次从节点读取。
      bl.append(bptr);
      return bl;
    }

    // 返回头部序号，调用者据此区分普通值与分片。
    uint64_t get_chunk_idx() const {
      return get_node_key().chunk_idx;
    }
  };
  
  // 只读扫描允许查看键值和序号。
  using const_iterator = iter_t<true>;
  // 可写游标用于布局内部追加和覆盖。
  using iterator = iter_t<false>;

  // 返回包含已删项的物理条目数，也是下一个位图下标。
  uint32_t get_size() const {
    ceph_le32 &size = *layout.template Pointer<0>(buf);
    return uint32_t(size);
  }

  // 从第五个布局字段读出 dup 入口，仅主链头的值用于寻址。
  laddr_t get_dup_head() const {
    laddr_le_t &dup_head = *layout.template Pointer<4>(buf);
    return laddr_t(dup_head);
  }

  // 读取同链较旧节点的逻辑地址，空地址表示链尾。
  laddr_t get_prev() const {
    laddr_le_t &prev = *layout.template Pointer<1>(buf);
    return laddr_t(prev);
  }

  // 定位小端计数，追加后通过它更新条目总数。
  ceph_le32 *get_size_ptr() {
    return L::Partial(1, 1, 1, 1, 1).template Pointer<0>(buf);
  }
  // 定位同链前驱字段，供改链或重置使用。
  laddr_le_t *get_node_addr_ptr() {
    return L::Partial(1, 1, 1, 1, 1).template Pointer<1>(buf);
  }
  // 定位末项起点字段，偏移相对条目区计算。
  ceph_le32 *get_last_pos_ptr() {
    return L::Partial(1, 1, 1, 1, 1).template Pointer<2>(buf);
  }
  // 获取可写位图位置，供整图替换。
  d_bitmap_le_t *get_d_bitmap_ptr() {
    return L::Partial(1, 1, 1, 1, 1).template Pointer<3>(buf);
  }
  // 只读路径从此位置取出删除标记快照。
  const d_bitmap_le_t *get_d_bitmap_ptr() const {
    return L::Partial(1, 1, 1, 1, 1).template Pointer<3>(buf);
  }
  // 定位主链头中保存 dup 逻辑地址的字段。
  laddr_le_t *get_dup_head_addr_ptr() {
    return L::Partial(1, 1, 1, 1, 1).template Pointer<4>(buf);
  }
  // 可写游标以第六个字段作为条目区基址。
  log_key_le_t *get_node_key_ptr() {
    return L::Partial(1, 1, 1, 1, 1).template Pointer<5>(buf);
  }
  // 只读游标与写入使用相同的条目区起点。
  const log_key_le_t *get_node_key_ptr() const {
    return L::Partial(1, 1, 1, 1, 1).template Pointer<5>(buf);
  }

  // 返回条目区相对整个节点起点的字节偏移。
  uint32_t get_start_off() const {
    return layout.Offset<5>();
  }

  // 直接定位物理末项，不自动跳过已删槽位。
  const_iterator iter_rbegin() const {
    return const_iterator(this, get_last_pos());
  }
  // 非空时由末项起点加末项长度得到只读尾后位置。
  const_iterator iter_end() const {
    const_iterator prev_iter(this, get_last_pos());
    auto last = prev_iter->get_node_key();
    // 空节点首尾重合，不把残留条目字节计入长度。
    return const_iterator(this, get_size() == 0 ? get_last_pos() :
      get_last_pos() + get_entry_size(last.key_len, last.val_len));
  }

  // 可写扫描从条目区偏移零开始。
  iterator iter_begin() {
    return iterator(
	this,
	0);
  }

  // 只读重载复用常量起始游标。
  const_iterator iter_begin() const {
    return iter_cbegin();
  }

  // 首项位置固定，是否存在条目由尾后位置判断。
  const_iterator iter_cbegin() const {
    return const_iterator(
	this,
	0);
  }

  // 可写尾后位置也是下一次普通追加的起点。
  iterator iter_end() {
    iterator prev_iter(this, get_last_pos());
    auto last = prev_iter->get_node_key();
    // 空节点沿用初始偏移，否则跨过整个末项。
    return iterator(this, get_size() == 0 ? get_last_pos() :
      get_last_pos() + get_entry_size(last.key_len, last.val_len));
  }

public:
  // 延迟装入的节点在获得缓冲区之前保持未绑定。
  LogKVNodeLayout() : buf(nullptr) {}

  // 一次性绑定当前版本的缓冲区及总字节数。
  void set_layout_buf(char *_buf, extent_len_t _len) {
    // 拒绝空缓冲区或重复绑定，避免游标指向不同版本。
    assert(_len > 0);
    assert(buf == nullptr);
    assert(_buf != nullptr);
    buf = _buf;
    len = _len;
  }

  // 将同链前驱转为小端逻辑地址写入节点头。
  void set_prev_node(laddr_t laddr) {
    laddr_le_t l;
    l = laddr;
    *get_node_addr_ptr() = l;
  }

  // 更新跨链入口，不改变同链遍历方向。
  void set_dup_head(laddr_t laddr) {
    laddr_le_t l;
    l = laddr;
    *get_dup_head_addr_ptr() = l;
  }

  // 记录物理项数，删除只改位图时该值不减。
  void set_size(uint32_t size) {
    ceph_le32 v(size);
    *get_size_ptr() = v;
  }

  // 保存末项头部起点，覆盖时从此处重新写入。
  void set_last_pos(uint32_t pos) {
    // 写入前检查偏移未超过整块字节数。
    ceph_assert(pos <= LOG_NODE_BLOCK_SIZE);
    ceph_le32 p;
    p = pos;
    *layout.template Pointer<2>(buf) = p;
  }

  // 读取相对条目区的末项起点，首项和空节点均可为零。
  uint32_t get_last_pos() const {
    ceph_le32 &pos = *layout.template Pointer<2>(buf);
    return uint32_t(pos);
  }

  // 返回主机序副本，修改副本不会直接改变节点。
  d_bitmap_t get_d_bitmap() const {
    const d_bitmap_le_t &bitmap = *get_d_bitmap_ptr();
    return d_bitmap_t(bitmap);
  }

  // 将整张删除图转成小端字并替换头部字段。
  void _set_d_bitmap(d_bitmap_t &_bitmap) {
    d_bitmap_le_t bitmap;
    bitmap = _bitmap;
    *get_d_bitmap_ptr() = bitmap;
  }

  // 在原有标记上合并闭区间，直接修改布局而不生成增量。
  void set_d_bitmap(size_t begin, size_t end) {
    auto bitmap = get_d_bitmap();
    bitmap.set_bitmap_range(begin, end);
    // 把更新后的副本写回，保留区间外的位。
    _set_d_bitmap(bitmap);
  }

  // 清空删除状态，使重置后的首条写入可见。
  void init_bitmap() {
    d_bitmap_t bitmap;
    bitmap.init();
    _set_d_bitmap(bitmap);
  }

  // 单项字节数包含固定头、键和本片值。
  uint16_t get_entry_size(size_t ksize, size_t vsize) const {
    return (sizeof(log_key_le_t) + ksize + vsize);
  }

  // 可追加空间只来自末项之后，删除位不会产生可追加空洞。
  uint32_t free_space() const {
    assert(capacity() >= used_space());
    return capacity() - used_space();
  }

  // 从总长度扣除节点头和布局对齐占用的字节。
  uint32_t capacity() const {
    return len
      - (reinterpret_cast<char*>(layout.template Pointer<5>(buf))
      - reinterpret_cast<char*>(layout.template Pointer<0>(buf)));
  }

  // 已用字节数相对条目区计算，包含被标记删除的内容。
  uint32_t used_space() const {
    // 空节点直接返回零，忽略重置前残留的条目头。
    if (get_size() == 0) {
      return 0;
    }
    const_iterator iter(this, get_last_pos());
    auto k = iter->get_node_key();
    // 末项起点加完整末项长度才是尾后偏移。
    return get_last_pos() + get_entry_size(k.key_len, k.val_len);
  }

  // 普通追加与增量重放共用同一套布局更新步骤。
  void _append(const std::string &key, const ceph::bufferlist &val) {
    iterator prev_iter(this, get_last_pos());
    auto last = prev_iter->get_node_key();
    // 空节点从零开始，已有条目时跨过原末项。
    uint32_t pos = get_size() == 0 ? get_last_pos() :
      get_last_pos() + get_entry_size(last.key_len, last.val_len);
    // 写入前要求新条目整体能放进剩余区域。
    assert(pos + get_entry_size(key.size(), val.length()) <= capacity());
    iterator next_iter(this, pos);
    // 先写长度及零序号，随后按头部长度写键值。
    next_iter.set_node_key(log_key_t(key.size(), val.length()));
    next_iter.set_node_val(key, val);
    // 只有已有末项时才推进起点，首项保持零偏移。
    if (get_size() >= 1) {
      set_last_pos(get_last_pos() + get_entry_size(last.key_len, last.val_len));
    }
    // 全部字节写好后把新槽位纳入遍历范围。
    set_size(get_size() + 1);
  }

  // 把分片作为新节点的第一项写入，保留从一开始的编号。
  void _append_multi_block_kv(const std::string &key, const ceph::bufferlist &val,
    const uint16_t idx) {
    iterator prev_iter(this, get_last_pos());
    auto last = prev_iter->get_node_key();
    iterator next_iter(this, get_size() == 0 ? get_last_pos() :
      get_last_pos() + get_entry_size(last.key_len, last.val_len));
    // 条目头只写本片长度，所有分片重复保存同一键名。
    next_iter.set_node_key(log_key_t(key.size(), val.length(), idx));
    next_iter.set_node_val(key, val);
    // 写分片要求原节点为空，因此末项起点仍是零。
    ceph_assert(get_size() == 0);
    set_size(get_size() + 1);
  }

  // 就地替换物理末项，保留槽位编号和条目总数。
  void _overwrite(const std::string &key, const ceph::bufferlist &val) {
    // 新条目可以长于旧条目，但末端不能越过条目区。
    assert(get_last_pos() + get_entry_size(key.size(), val.length())
      <= capacity());
    iterator iter(this, get_last_pos());
    // 重写头和值后，新长度决定下一次追加位置。
    iter.set_node_key(log_key_t(key.size(), val.length()));
    iter.set_node_val(key, val);
  }

  // 将已选定的普通条目写入布局，增量由上层记录。
  void append(
    const std::string &key,
    const ceph::bufferlist &val) {
    _append(key, val);
  }

  // 按调用方已验证的覆盖条件替换末项。
  void overwrite(
    const std::string &key,
    const ceph::bufferlist &val) {
    _overwrite(key, val);
  }

  // 重置头部即可使旧条目不可达，无需抹除整个数据区。
  void init_vars() {
    // 清除删除位并把下次写入位置恢复为首项。
    init_bitmap();
    set_last_pos(0); 
    set_size(0);
    // 两条链接都恢复为空，保留旧链时需在重置后重新设置。
    set_prev_node(L_ADDR_NULL);
    set_dup_head(L_ADDR_NULL);
  }

  // 按末项起点取出键，调用方应先确认节点非空。
  std::string get_last_key() const {
    const_iterator iter(this, get_last_pos());
    return iter->get_key();
  }

  // 返回覆盖相对现有末项的有符号字节增量。
  int _ow_gap_from_last_entry(const size_t key, const size_t val);
  // 允许事务节点直接调用布局内部的写入原语。
  friend class LogNode;
};

// 把日志布局接入逻辑区间缓存，负责写时复制和增量重放。
struct LogNode 
  : LogicalChildNode,
    LogKVNodeLayout {
  // 缓存据此识别日志节点的区间类型。
  static constexpr extent_types_t TYPE = extent_types_t::LOG_NODE;
  // 用已分配缓冲区创建新节点并初始化两条空链接。
  explicit LogNode(ceph::bufferptr &&ptr) : LogicalChildNode(std::move(ptr)) {
    // 绑定基类接管的缓冲区，使后续布局操作写入同一块内存。
    set_layout_buf(this->get_bptr().c_str(), this->get_bptr().length());
    set_prev_node(L_ADDR_NULL);
    set_dup_head(L_ADDR_NULL);
  }
  // 仅给长度时延迟绑定，等缓存装入实际数据后再解释布局。
  explicit LogNode(extent_len_t length) : LogicalChildNode(length) {}

  /*
   * The copy a transaction changes: it has its own buffer, so a change goes
   * into the buffer at once and every later lookup in the transaction sees
   * it, while other transactions keep reading the committed version. The
   * changes are also recorded in delta_buffer for the journal.
   */
  // 事务副本必须把布局重新指向自己的缓冲区。
  LogNode(const LogNode &rhs)
    : LogicalChildNode(rhs) {
    // 绑定复制后的字节，避免通过旧指针改动已提交版本。
    set_layout_buf(this->get_bptr().c_str(), this->get_bptr().length());
  }
  // 缓冲区生命期由基类管理，布局没有额外释放动作。
  ~LogNode() {}

  // 缓存请求可写版本时从干净的源节点复制。
  CachedExtentRef duplicate_for_write(Transaction&) final {
    // 源节点不能带有尚未取走的增量，副本从空操作序列开始。
    assert(delta_buffer.empty());
    return CachedExtentRef(new LogNode(*this));
  }

  // 向区间缓存报告此实例的持久化类型。
  crimson::os::seastore::extent_types_t get_type() const {
    return extent_types_t::LOG_NODE;
  }

  // 提交准备阶段取走当前事务积累的操作序列。
  ceph::bufferlist get_delta() {
    ceph::bufferlist bl;
    // 没有修改时返回空列表，避免编码空操作集合。
    if (!delta_buffer.empty()) {
      // 先编码后清空，节点缓冲区已包含这些修改。
      encode(delta_buffer, bl);
      // The changes are already in the buffer: once they are in the
      // record, the record of them is not needed.
      delta_buffer.clear();
    }
    return bl;
  }

  // 恢复时把非空增量解码到独立队列并按原顺序应用。
  void apply_delta(const ceph::bufferlist &bl) {
    assert(bl.length());
    delta_buffer_t buffer;
    auto bptr = bl.cbegin();
    // 临时队列与本地待提交队列分开，避免恢复动作再次提交。
    decode(buffer, bptr);
    // 在已有节点内容上重放，得到本次记录对应的版本。
    buffer.replay(*this);
  }

  // The changes of this transaction, for get_delta(). They are already in
  // the buffer.
  // 保存本事务对已有节点的修改，取走增量后清空。
  mutable delta_buffer_t delta_buffer;
  // 仅修改既有版本时记录增量，新分配节点直接保存整块内容。
  delta_buffer_t *maybe_get_delta_buffer() const {
    return is_mutation_pending() ? &delta_buffer : nullptr;
  }

  // 在空的新节点写一片，序号一对应原值开头。
  void append_multi_block_kv(Transaction &t, const std::string &key,
    const ceph::bufferlist &val, const uint16_t idx);

  // 追加普通键值并按当前节点状态决定是否记录增量。
  void append_kv(Transaction &t, const std::string &key,
    const ceph::bufferlist &val);

  // 覆盖已确认有效的末项，沿用其位图位置。
  void overwrite_kv(Transaction &t, const std::string &key,
    const ceph::bufferlist &val);

  /*
   * Set laddr in the node. If the LogNode is mutating, also record it in
   * delta_buffer for the journal.
   */
  // 用可重放的方式修改同链前驱。
  void set_prev_addr(laddr_t l);

  // 清空头部状态，恢复链接由调用方另行记录。
  void set_init_vars();

  // 选择读取值时构造返回缓冲区的方式。
  enum class copy_t : uint8_t {
    // 先构造 bufferptr 再接入列表，供删除探测使用。
    SHALLOW,
    // 直接将指定长度的值字节追加到列表。
    DEEP,
  };
  // 沿用管理器的可选值返回类型，保留未命中语义。
  using get_value_ret = OMapManager::omap_get_value_ret;
  // 只查当前节点的存活条目，跨节点查找由管理器继续。
  get_value_ret get_value(const std::string &key, copy_t c = copy_t::DEEP);

  // 保存新 dup 头的地址并按需记录增量。
  void set_dup_head_addr(laddr_t laddr);

  // 接收完整位图的编码结果，同步变更记录和节点头。
  void append_remove(ceph::bufferlist bl);

  // Remove all matching keys in LogNode
  // 标记所有同名槽位，返回是否曾遇到该键。
  bool remove_entry(std::string_view key);

  // 仅标记末项，不向前移动追加位置。
  void remove_last_entry();

  // 按物理下标闭区间合并删除位并记录变化。
  void set_cur_bitmap(uint32_t begin, uint32_t end);
  // 一次写回调用方已经合并的位图。
  void set_bitmap(d_bitmap_t map);

  // start and end should exist in the node
  // 批量标记键名闭区间，函数体直接解引用两个边界。
  std::optional<std::string> remove_entries(std::optional<std::string> start,
    std::optional<std::string> end)
  {
    // 两个可选参数都必须有值，缺省上界在此处没有特殊分支。
    std::string_view s(*start);
    std::string_view e(*end);
    // 两端相同则按单键删除，未找到时返回空可选值。
    if (s == e) {
      if (remove_entry(*start)) {
	return *start;
      }
      return std::nullopt;
    }

    // 普通区间从首个物理槽位开始，位图下标随游标同步推进。
    auto iter = iter_begin();

    uint32_t index = 0;
    bool remove = false;
    std::string last;
    // 先在快照上合并所有命中位，保留之前的删除状态。
    d_bitmap_t map = get_d_bitmap();
    // 遍历物理项，已经删除的键再次置位也不会恢复。
    while(iter != iter_end()) {
      auto key = iter->get_key();
      // 按字典序包含两端，保存最后遇到的匹配键。
      if (s <= key && key <= e) {
	map.set_bitmap(index);
	remove = true;
	last = key;
      }
      // 未命中也必须推进下标，使位图与物理顺序一致。
      index++;
      iter++;
    };
    // 有匹配时才将整张图作为一次修改写回。
    if (remove) {
      set_bitmap(map);
    }
    // 普通区间无匹配时这里仍返回空字符串包装成的可选值。
    return last;
  }

  // 所有已分配位置都已删除或从未写入时可重置或摘链。
  bool is_removable();

  // 检查最小存活日志键是否已超过范围上界。
  bool log_has_larger_than(std::string_view str) const;

  // 仅当存在存活日志且全部低于下界时可停止向旧节点查找。
  bool log_less_than(std::string_view str) const;

  // 物理键范围预查结果用于决定是否申请可写节点。
  enum class range_t : uint8_t {
    // 至少一个槽位落入区间，可能已经标记删除。
    HAS_BETWEEN,
    // 没有物理键落入给定区间。
    NO_BETWEEN,
  };

  // 下界必须存在，上界可缺省，预查不修改节点。
  range_t has_between(const std::optional<std::string>& start,
    const std::optional<std::string>& end);

  /*
   * Invoke fn(entry, index) for every entry of this node that is not marked
   * deleted, stopping early if fn returns true. Defined here rather than in
   * the .cc so that callers outside log_node.cc can scan a node without
   * materialising its keys.
   */
  // 只向回调交付存活项及物理序号，返回真即停止本节点扫描。
  template <typename F>
  void for_each_live_entry(F&& fn) const {
    // 本轮扫描共用一份位图快照。
    d_bitmap_t bitmap = get_d_bitmap();
    uint32_t index = 0;
    auto iter = iter_begin();
    // 以字节游标到达尾后位置作为结束条件。
    while (iter != iter_end()) {
      // 删除位为一的槽位不交给读取或批量匹配回调。
      if (!bitmap.is_set(index)) {
	// 回调已获得所需结果时跳过余下条目。
	if (fn(*iter, index)) {
	  return;
	}
      }
      // 无论是否已删，字节游标和位图下标都要前移。
      ++iter;
      ++index;
    }
  }

  // 将本节点符合边界的值合入结果，分片放在已收集的后半段之前。
  void list(const std::optional<std::string> &first,
    const std::optional<std::string> &last,
    std::map<std::string, bufferlist> &kvs);

  std::ostream &print_detail_l(std::ostream &out) const final;

  // 从主链头取出访问 dup 链所需的地址。
  laddr_t get_dup_head_addr() const {
    return this->get_dup_head();
  }

  // 同链向旧节点遍历使用此地址，空值结束遍历。
  laddr_t get_prev_addr() const {
    return this->get_prev();
  }

  // 返回含已删项在内的条目区占用字节数。
  uint32_t use_space() const {
    return this->used_space();
  }

  // 返回扣除固定布局后的条目区总字节数。
  uint32_t get_capacity() const {
    return this->capacity();
  }

  // 只有存活的末尾 _fastinfo 允许被下一条日志覆盖。
  bool can_ow();

  // 计算覆盖时额外需要的非负字节数。
  int ow_gap_from_last_entry(const size_t key, const size_t val);

  // 覆盖路径按增长量判断，追加 _fastinfo 时还预留后续空间。
  bool expect_overflow(const std::string &key, size_t vsize, bool can_ow);
  // 普通追加同时受删除位数量和条目区字节数限制。
  bool expect_overflow(size_t ksize, size_t vsize) const {
    // 新槽位超出位图表示范围时必须换头。
    if (get_size() + 1 > d_bitmap_t::MAX_ENTRY) {
      return true;
    }
    // 位图尚有位置时再检查完整键值条目的字节数。
    return free_space() < get_entry_size(ksize, vsize);
  }

  // 假定键及头部可放入空节点，计算该键每片最多可放的值字节数。
  size_t get_max_val_length(size_t ksize) {
    return (capacity() - get_entry_size(ksize, 0));
  }

  // 编号一且键名相同才是本次递归拼接的起点。
  bool is_first_multi_block(const std::string &key) const {
    auto iter = iter_begin();
    return (iter->get_chunk_idx() == 1 && iter->get_key_view() == key);
  }

  // True if the first entry is a live chunk. A node whose chunk was removed
  // can stay for the plain entries after it.
  // 分片只能位于首槽，后续普通项不影响这项判断。
  bool has_multi_block_kv() const {
    // 首槽为空或已删除时，即使残留序号也按普通节点处理。
    if (get_size() == 0 || get_d_bitmap().is_set(0)) {
      return false;
    }
    // 正序号表示此节点开头存有有效分片。
    return iter_begin()->get_chunk_idx() >= 1;
  }

  // 点查还要核对键名，避免把同节点后续普通键当作分片。
  bool has_multi_block_kv(const std::string &key) const {
    return has_multi_block_kv() && iter_begin()->get_key_view() == key;
  }

  // 提交准备时检查普通事务的增量已被缓存取走。
  void prepare_commit(Transaction &t) final {
    // 重写事务直接跳过此检查。
    if (is_rewrite_transaction(t.get_src())) {
      return;
    }
    // get_delta() has already put the changes in the record and cleared
    // delta_buffer.
    // 非重写路径仍有待编码操作意味着记录准备顺序不符。
    assert(delta_buffer.empty());
  }

  // 延迟读取完成后将布局绑定到完整的节点缓冲区。
  void on_fully_loaded() final {
    this->set_layout_buf(this->get_bptr().c_str(), this->get_bptr().length());
  }

  // 缓存直接设置缓冲区时也要建立布局视图。
  void on_set_bptr() final {
    this->set_layout_buf(this->get_bptr().c_str(), this->get_bptr().length());
  }

  // 首次供调用方使用前设置内存范围，不改动节点的持久化头。
  void init_range(std::string _begin, std::string _end) {
    // 两个端点均应尚未赋值，防止重复初始化范围。
    assert(begin.empty());
    assert(end.empty());
    begin = std::move(_begin);
    end = std::move(_end);
  }

  // 装入时传入的范围起点，区别于首个存活键。
  std::string begin;
  // 装入时传入的范围终点，不随末项追加而移动。
  std::string end;
};

}
WRITE_CLASS_DENC_BOUNDED(crimson::os::seastore::log_manager::log_key_t)
WRITE_CLASS_DENC_BOUNDED(crimson::os::seastore::log_manager::d_bitmap_t)

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::os::seastore::log_manager::LogNode> : fmt::ostream_formatter {};
#endif

