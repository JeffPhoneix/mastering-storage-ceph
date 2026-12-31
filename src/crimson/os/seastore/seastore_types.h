// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <deque>
#include <limits>
#include <numeric>
#include <optional>
#include <iostream>
#include <vector>
#include <boost/core/ignore_unused.hpp>

#include <seastar/core/lowres_clock.hh>

#include "include/byteorder.h"
#include "include/denc.h"
#include "include/encoding.h"
#include "include/buffer.h"
#include "include/intarith.h"
#include "include/interval_set.h"
#include "include/uuid.h"
#include "include/rados.h"

#include "crimson/common/errorator.h"

#ifndef SEASTORE_LADDR_USE_BOOST_U128
#define SEASTORE_LADDR_USE_BOOST_U128 0
#endif

#if !defined (__SIZEOF_INT128__) || SEASTORE_LADDR_USE_BOOST_U128
#include <boost/multiprecision/cpp_int.hpp>
#endif

namespace crimson::os::seastore {

// 底层设备读写失败通过这一错误集合沿异步调用链返回。
using base_ertr = crimson::errorator<
  crimson::ct_error::input_output_error>;

// 将请求标志归并成缓存访问策略，供读写路径统一判断。
class cache_hint_t {
  enum hint_t {
    TOUCH,
    NOCACHE
  };
public:
  // 普通访问允许更新缓存热度。
  static constexpr cache_hint_t get_touch() {
    return hint_t::TOUCH;
  }
  // 后台读取可显式请求不提升缓存热度。
  static constexpr cache_hint_t get_nocache() {
    return hint_t::NOCACHE;
  }
  // 未指定特殊建议时沿用成员的默认策略。
  cache_hint_t(uint32_t flags) {
    // 任一标志置位都会选择不缓存策略，两者无需同时出现。
    if (unlikely(flags & CEPH_OSD_OP_FLAG_FADVISE_DONTNEED) ||
	unlikely(flags & CEPH_OSD_OP_FLAG_FADVISE_NOCACHE)) {
      hint = NOCACHE;
    }
  }
  // 比较归并后的策略，原始请求的其他标志不参与。
  bool operator==(const cache_hint_t &other) const {
    return hint == other.hint;
  }
  bool operator!=(const cache_hint_t &other) const {
    return hint != other.hint;
  }
private:
  // 内部工厂直接传入策略，绕过请求标志解析。
  constexpr cache_hint_t(hint_t hint) : hint(hint) {}
  // 默认按普通访问处理。
  hint_t hint = hint_t::TOUCH;
};

// 供没有原始请求标志的调用点显式选择访问策略。
inline constexpr cache_hint_t CACHE_HINT_TOUCH = cache_hint_t::get_touch();
inline constexpr cache_hint_t CACHE_HINT_NOCACHE = cache_hint_t::get_nocache();

/* using a special xattr key "omap_header" to store omap header */
  // 对象映射表头通过这个扩展属性键访问。
  const std::string OMAP_HEADER_XATTR_KEY = "omap_header";

// 事务标识与日志位置分开编号，零表示空标识。
using transaction_id_t = uint64_t;
constexpr transaction_id_t TRANS_ID_NULL = 0;

/*
 * Note: NULL value is usually the default and max value.
 */

// 树深度在内存中用本机字节序，嵌入持久化根时用小端。
using depth_t = uint32_t;
using depth_le_t = ceph_le32;

// 初始化磁盘字段时显式转换深度的字节序。
inline depth_le_t init_depth_le(uint32_t i) {
  return ceph_le32(i);
}

// 校验值占四字节，零用作空校验值。
using checksum_t = uint32_t;
using checksum_le_t = ceph_le32;
constexpr checksum_t CRC_NULL = 0;

// XXX: It happens to be true that the width of node
// 	index in lba and omap tree are the same.
// 节点内的位置按槽编号，最大值留给无效位置。
using btreenode_pos_t = uint16_t;
constexpr auto BTREENODE_POS_MAX = std::numeric_limits<btreenode_pos_t>::max();
constexpr auto BTREENODE_POS_NULL = BTREENODE_POS_MAX;

// Immutable metadata for seastore to set at mkfs time
// 设备元数据携带所属存储实例的身份。
struct seastore_meta_t {
  // 同一实例的设备共享这个标识。
  uuid_d seastore_id;

  // 版本一的编码只包含实例标识。
  DENC(seastore_meta_t, v, p) {
    DENC_START(1, 1, p);
    denc(v.seastore_id, p);
    DENC_FINISH(p);
  }
};

std::ostream& operator<<(std::ostream& out, const seastore_meta_t& meta);

// 检查字节偏移能否被指定的非零对齐粒度整除。
bool is_aligned(uint64_t offset, uint64_t alignment);

// identifies a specific physical device within seastore
// 物理地址最高八位同时区分设备和特殊地址。
using device_id_t = uint8_t;

constexpr auto DEVICE_ID_BITS = std::numeric_limits<device_id_t>::digits;

constexpr device_id_t DEVICE_ID_MAX = std::numeric_limits<device_id_t>::max();
// 从最大编号向下预留空地址、两种相对地址和延迟分配标记。
constexpr device_id_t DEVICE_ID_NULL = DEVICE_ID_MAX;
constexpr device_id_t DEVICE_ID_RECORD_RELATIVE = DEVICE_ID_MAX - 1;
constexpr device_id_t DEVICE_ID_BLOCK_RELATIVE = DEVICE_ID_MAX - 2;
constexpr device_id_t DEVICE_ID_DELAYED = DEVICE_ID_MAX - 3;
// for tests which generate fake paddrs
constexpr device_id_t DEVICE_ID_FAKE = DEVICE_ID_MAX - 4;
// 零填充映射和根块各自使用独立标记。
constexpr device_id_t DEVICE_ID_ZERO = DEVICE_ID_MAX - 5;
constexpr device_id_t DEVICE_ID_ROOT = DEVICE_ID_MAX - 6;
// 真实设备编号到此为止，分段设备只使用最高位为零的部分。
constexpr device_id_t DEVICE_ID_MAX_VALID = DEVICE_ID_MAX - 7;
constexpr device_id_t DEVICE_ID_MAX_VALID_SEGMENT = DEVICE_ID_MAX >> 1;
constexpr device_id_t DEVICE_ID_SEGMENTED_MIN = 0;
constexpr device_id_t DEVICE_ID_RANDOM_BLOCK_MIN = 
  1 << (std::numeric_limits<device_id_t>::digits - 1);

struct device_id_printer_t {
  device_id_t id;
};

std::ostream &operator<<(std::ostream &out, const device_id_printer_t &id);

// 解析设备名的数字后缀，叠加编号基值，失败返回空值。
std::optional<device_id_t> parse_device_id(
  const seastar::sstring &name,
  device_id_t base);

constexpr std::string CACHE_DEV_PREFIX = "block_cache";

// 1 bit in paddr_t to identify the absolute physical address type
// 地址类别决定低位应解释为段号与段内偏移还是设备偏移。
enum class paddr_types_t {
  SEGMENT = 0,
  RANDOM_BLOCK = 1,
  RESERVED = 2
};

// 只根据地址中的设备编号选择解码布局。
constexpr paddr_types_t device_id_to_paddr_type(device_id_t id) {
  // 先排除高端保留值，避免把相对地址当成随机块地址。
  if (id > DEVICE_ID_MAX_VALID) {
    return paddr_types_t::RESERVED;
  } else if ((id & 0x80) == 0) {
    // 剩余编号以最高位区分分段设备和随机块设备。
    return paddr_types_t::SEGMENT;
  } else {
    return paddr_types_t::RANDOM_BLOCK;
  }
}

// 只有列出的特殊标记允许携带偏移，空地址和零填充地址必须留零。
constexpr bool has_device_off(device_id_t id) {
  return id == DEVICE_ID_RECORD_RELATIVE ||
         id == DEVICE_ID_BLOCK_RELATIVE ||
         id == DEVICE_ID_DELAYED ||
         id == DEVICE_ID_FAKE ||
         id == DEVICE_ID_ROOT;
}

// internal segment id type of segment_id_t below, with the top
// "DEVICE_ID_BITS" bits representing the device id of the segment.
// 全局段号把设备编号和设备内段号压入四字节。
using internal_segment_id_t = uint32_t;
constexpr auto SEGMENT_ID_BITS = std::numeric_limits<internal_segment_id_t>::digits;

// segment ids without a device id encapsulated
// 设备内段号占低二十四位，可直接索引该设备的段表。
using device_segment_id_t = uint32_t;
constexpr auto DEVICE_SEGMENT_ID_BITS = SEGMENT_ID_BITS - DEVICE_ID_BITS;
constexpr device_segment_id_t DEVICE_SEGMENT_ID_MAX = (1 << DEVICE_SEGMENT_ID_BITS) - 1;

// Identifies segment location on disk, see SegmentManager,
// 段号标识物理槽位，槽位复用后的写入轮次由段序号区分。
struct segment_id_t {
public:
  // segment_id_t() == MAX_SEG_ID == NULL_SEG_ID
  // 默认取分段地址空间的末端作为空段号。
  segment_id_t()
    : segment_id_t(DEVICE_ID_MAX_VALID_SEGMENT, DEVICE_SEGMENT_ID_MAX) {}

  // 由设备和局部段号构造与磁盘编码一致的全局键。
  segment_id_t(device_id_t id, device_segment_id_t _segment)
    : segment_id_t(make_internal(id, _segment)) {}

  // 从完整编码恢复时要求设备属于分段后端。
  segment_id_t(internal_segment_id_t _segment)
    : segment(_segment) {
    assert(device_id_to_paddr_type(device_id()) == paddr_types_t::SEGMENT);
  }

  // 右移去掉局部段号，取得段表的第一层下标。
  [[gnu::always_inline]]
  constexpr device_id_t device_id() const {
    return static_cast<device_id_t>(segment >> DEVICE_SEGMENT_ID_BITS);
  }

  // 屏蔽设备位后得到第二层下标。
  [[gnu::always_inline]]
  constexpr device_segment_id_t device_segment_id() const {
    constexpr internal_segment_id_t _SEGMENT_ID_MASK = (1u << DEVICE_SEGMENT_ID_BITS) - 1;
    return segment & _SEGMENT_ID_MASK;
  }

  // 相等判断同时覆盖设备编号和局部段号。
  bool operator==(const segment_id_t& other) const {
    return segment == other.segment;
  }
  bool operator!=(const segment_id_t& other) const {
    return segment != other.segment;
  }
  // 无符号编码的顺序先按设备，再按设备内段号。
  bool operator<(const segment_id_t& other) const {
    return segment < other.segment;
  }
  bool operator<=(const segment_id_t& other) const {
    return segment <= other.segment;
  }
  bool operator>(const segment_id_t& other) const {
    return segment > other.segment;
  }
  bool operator>=(const segment_id_t& other) const {
    return segment >= other.segment;
  }

  // 序列化时两个下标作为一个整数传递。
  DENC(segment_id_t, v, p) {
    denc(v.segment, p);
  }

  // 编译期构造边界常量时由调用方保证编号合法。
  static constexpr segment_id_t create_const(
      device_id_t id, device_segment_id_t segment) {
    return segment_id_t(id, segment, const_t{});
  }

private:
  struct const_t {};
  constexpr segment_id_t(device_id_t id, device_segment_id_t _segment, const_t)
    : segment(make_internal(id, _segment)) {}

  // 局部编号须能装入低二十四位，这里直接与高位设备号合并。
  constexpr static inline internal_segment_id_t make_internal(
    device_id_t d_id,
    device_segment_id_t s_id) {
    return static_cast<internal_segment_id_t>(s_id) |
      (static_cast<internal_segment_id_t>(d_id) << DEVICE_SEGMENT_ID_BITS);
  }

  // 保留完整编码以便比较和嵌入物理地址。
  internal_segment_id_t segment;

  friend struct segment_id_le_t;
  friend struct paddr_t;
};

std::ostream &operator<<(std::ostream &out, const segment_id_t&);

// ondisk type of segment_id_t
// 紧凑布局以小端整数保存全局段号。
struct __attribute__((packed)) segment_id_le_t {
  ceph_le32 segment = ceph_le32(segment_id_t().segment);

  // 写入时一次转换两个下标组成的整数。
  segment_id_le_t(const segment_id_t id) :
    segment(ceph_le32(id.segment)) {}

  // 读出时复用全局段号的类型检查。
  operator segment_id_t() const {
    return segment_id_t(segment);
  }
};

// 遍历下界从首设备首段开始，最大组合兼作空值。
constexpr segment_id_t MIN_SEG_ID = segment_id_t::create_const(0, 0);
// segment_id_t() == MAX_SEG_ID == NULL_SEG_ID
constexpr segment_id_t MAX_SEG_ID =
  segment_id_t::create_const(DEVICE_ID_MAX_VALID_SEGMENT, DEVICE_SEGMENT_ID_MAX);
constexpr segment_id_t NULL_SEG_ID = MAX_SEG_ID;

/* Monotonically increasing segment seq, uniquely identifies
 * the incarnation of a segment */
// 段序号区分同一物理段的不同使用轮次，最大值表示未知。
using segment_seq_t = uint64_t;
static constexpr segment_seq_t MAX_SEG_SEQ =
  std::numeric_limits<segment_seq_t>::max();
static constexpr segment_seq_t NULL_SEG_SEQ = MAX_SEG_SEQ;

// 日志段存放事务记录，带外段存放另行写出的区间，两者分别编号。
enum class segment_type_t : uint8_t {
  JOURNAL = 0,
  OOL,
  NULL_SEG,
};

std::ostream& operator<<(std::ostream& out, segment_type_t t);

struct segment_seq_printer_t {
  segment_seq_t seq;
};

std::ostream& operator<<(std::ostream& out, segment_seq_printer_t seq);

/**
 * segment_map_t
 *
 * Compact templated mapping from a segment_id_t to a value type.
 */
// 为各设备维护稠密的局部段表，允许设备编号之间留空。
template <typename T>
class segment_map_t {
public:
  // 先建外层槽位，尚未注册的设备没有段条目。
  segment_map_t() {
    // initializes top vector with 0 length vectors to indicate that they
    // are not yet present
    device_to_segments.resize(DEVICE_ID_MAX_VALID);
  }
  // 注册时为该设备的每个段复制一份初始状态。
  void add_device(device_id_t device, std::size_t segments, const T& init) {
    ceph_assert(device <= DEVICE_ID_MAX_VALID);
    // 已注册设备不能重复扩表，否则总段数会重复累计。
    ceph_assert(device_to_segments[device].size() == 0);
    ceph_assert(segments > 0);
    device_to_segments[device].resize(segments, init);
    // 只把本次新增的局部段数计入全局总数。
    total_segments += segments;
  }
  // 清空全部设备后恢复可按设备号索引的空表。
  void clear() {
    device_to_segments.clear();
    device_to_segments.resize(DEVICE_ID_MAX_VALID);
    total_segments = 0;
  }

  // 修改段状态前要求设备已注册且局部段号在表内。
  T& operator[](segment_id_t id) {
    assert(id.device_segment_id() < device_to_segments[id.device_id()].size());
    return device_to_segments[id.device_id()][id.device_segment_id()];
  }
  // 只读查询直接借用原条目，避免复制段状态。
  const T& operator[](segment_id_t id) const {
    assert(id.device_segment_id() < device_to_segments[id.device_id()].size());
    return device_to_segments[id.device_id()][id.device_segment_id()];
  }

  // 对外来段号先检查设备范围，再检查该设备实际拥有的段数。
  bool contains(segment_id_t id) {
    bool b = id.device_id() < device_to_segments.size();
    // 设备号越界时不得继续访问内层数组。
    if (!b) {
      return b;
    }
    b = id.device_segment_id() < device_to_segments[id.device_id()].size();
    return b;
  }

  // 从首个非空设备开始遍历，空表直接得到尾迭代器。
  auto begin() {
    return iterator<false>::lower_bound(*this, 0, 0);
  }
  // 只读遍历保留底层段状态的常量属性。
  auto begin() const {
    return iterator<true>::lower_bound(*this, 0, 0);
  }

  // 尾位置由统一的设备哨兵表示。
  auto end() {
    return iterator<false>::end_iterator(*this);
  }
  auto end() const {
    return iterator<true>::end_iterator(*this);
  }

  // 单设备遍历要求该设备非空，不能悄悄跳到下一设备。
  auto device_begin(device_id_t id) {
    auto ret = iterator<false>::lower_bound(*this, id, 0);
    assert(ret->first.device_id() == id);
    return ret;
  }
  // 用后续首个有效条目界定本设备的半开区间。
  auto device_end(device_id_t id) {
    return iterator<false>::lower_bound(*this, id + 1, 0);
  }

  // 返回所有已注册设备的段数之和，空设备槽不计入。
  size_t size() const {
    return total_segments;
  }

private:
  // 迭代器把两层下标展开成全局段号与状态引用。
  template <bool is_const = false>
  class iterator {
    /// points at set being iterated over
    // 借用原表，遍历期间必须保持对应存储有效。
    std::conditional_t<
      is_const,
      const segment_map_t &,
      segment_map_t &> parent;

    /// points at current device, or DEVICE_ID_MAX_VALID if is_end()
    // 外层下标到达哨兵后不能再解引用。
    device_id_t device_id;

    /// segment at which we are pointing, 0 if is_end()
    // 内层下标在切换设备时归零。
    device_segment_id_t device_segment_id;

    /// holds referent for operator* and operator-> when !is_end()
    // 当前位置缓存键和引用，推进后会重新构造这对值。
    std::optional<
      std::pair<
        const segment_id_t,
	std::conditional_t<is_const, const T&, T&>
	>> current;

    // 外层数组的长度同时充当尾位置。
    bool is_end() const {
      return device_id == DEVICE_ID_MAX_VALID;
    }

    // 将空设备或刚越过末段的位置推进到下一有效条目。
    void find_valid() {
      assert(!is_end());
      auto &device_vec = parent.device_to_segments[device_id];
      // 当前设备为空或已耗尽时才需要跨设备查找。
      if (device_vec.size() == 0 ||
	  device_segment_id == device_vec.size()) {
	// 逐个跳过未注册的槽，先检查边界再取数组元素。
	while (++device_id < DEVICE_ID_MAX_VALID &&
	       parent.device_to_segments[device_id].size() == 0);
	device_segment_id = 0;
      }
      // 到达末尾就撤销旧引用，防止仍指向上一段。
      if (is_end()) {
	current = std::nullopt;
      } else {
	// 重新组合全局键，值仍引用原表中的条目。
	current.emplace(
	  segment_id_t{device_id, device_segment_id},
	  parent.device_to_segments[device_id][device_segment_id]
	);
      }
    }

    // 构造时只记录起点，由查找入口补齐当前条目。
    iterator(
      decltype(parent) &parent,
      device_id_t device_id,
      device_segment_id_t device_segment_id)
      : parent(parent), device_id(device_id),
	device_segment_id(device_segment_id) {}

  public:
    // 从给定设备和局部位置开始找首个可访问段。
    static iterator lower_bound(
      decltype(parent) &parent,
      device_id_t device_id,
      device_segment_id_t device_segment_id) {
      // 尾哨兵没有对应数组元素，必须在查表前返回。
      if (device_id == DEVICE_ID_MAX_VALID) {
	return end_iterator(parent);
      } else {
	auto ret = iterator{parent, device_id, device_segment_id};
	// 起点可能是设备编号之间的空槽。
	ret.find_valid();
	return ret;
      }
    }

    // 尾迭代器统一使用局部下标零，便于与自然遍历结束的位置比较。
    static iterator end_iterator(
      decltype(parent) &parent) {
      return iterator{parent, DEVICE_ID_MAX_VALID, 0};
    }

    // 每次先尝试同一设备的下一段，再处理跨设备推进。
    iterator<is_const>& operator++() {
      assert(!is_end());
      ++device_segment_id;
      find_valid();
      return *this;
    }

    // 同表内两个下标都一致才表示同一位置。
    bool operator==(iterator<is_const> rit) {
      return (device_id == rit.device_id &&
	      device_segment_id == rit.device_segment_id);
    }

    bool operator!=(iterator<is_const> rit) {
      return !(*this == rit);
    }

    // 只读访问只允许观察段状态。
    template <bool c = is_const, std::enable_if_t<c, int> = 0>
    const std::pair<const segment_id_t, const T&> *operator->() {
      assert(!is_end());
      return &*current;
    }
    // 可写访问仍固定段号，允许原地修改关联状态。
    template <bool c = is_const, std::enable_if_t<!c, int> = 0>
    std::pair<const segment_id_t, T&> *operator->() {
      assert(!is_end());
      return &*current;
    }

    // 解引用的可写性随父表变化。
    using reference = std::conditional_t<
      is_const, const std::pair<const segment_id_t, const T&>&,
      std::pair<const segment_id_t, T&>&>;
    // 尾位置没有缓存条目，调用者须先判尾。
    reference operator*() {
      assert(!is_end());
      return *current;
    }
  };

  /**
   * device_to_segments
   *
   * device -> segment -> T mapping.  device_to_segments[d].size() > 0 iff
   * device <d> has been added.
   */
  // 外层按设备编号寻址，内层按设备内段号寻址。
  std::vector<std::vector<T>> device_to_segments;

  /// total number of added segments
  // 注册时累加，清空时重置，遍历不会改变计数。
  size_t total_segments = 0;
};

/**
 * paddr_t
 *
 * <segment, offset> offset on disk, see SegmentManager
 *
 * May be absolute, record_relative, or block_relative.
 *
 * Blocks get read independently of the surrounding record,
 * so paddrs embedded directly within a block need to refer
 * to other blocks within the same record by a block_relative
 * addr relative to the block's own offset.  By contrast,
 * deltas to existing blocks need to use record_relative
 * addrs relative to the first block of the record.
 *
 * Fresh extents during a transaction are refered to by
 * record_relative paddrs.
 */

// 两种后端和特殊标记共用一个六十四位物理地址。
using internal_paddr_t = uint64_t;
constexpr auto PADDR_BITS = std::numeric_limits<internal_paddr_t>::digits;

/**
 * device_off_t
 *
 * Offset within a device, may be negative for relative offsets.
 */
// 设备偏移按字节计，扣除设备编号后剩余五十六位含符号位。
using device_off_t = int64_t;
using u_device_off_t = uint64_t;
constexpr auto DEVICE_OFF_BITS = PADDR_BITS - DEVICE_ID_BITS;
constexpr auto DEVICE_OFF_MAX =
    std::numeric_limits<device_off_t>::max() >> DEVICE_ID_BITS;
constexpr auto DEVICE_OFF_MIN = -(DEVICE_OFF_MAX + 1);

/**
 * segment_off_t
 *
 * Offset within a segment on disk, may be negative for relative offsets.
 */
// 段内字节偏移占低三十二位，实际位置要求非负。
using segment_off_t = int32_t;
using u_segment_off_t = uint32_t;
constexpr auto SEGMENT_OFF_MAX = std::numeric_limits<segment_off_t>::max();
constexpr auto SEGMENT_OFF_MIN = std::numeric_limits<segment_off_t>::min();
constexpr auto SEGMENT_OFF_BITS = std::numeric_limits<u_segment_off_t>::digits;
static_assert(PADDR_BITS == SEGMENT_ID_BITS + SEGMENT_OFF_BITS);

// 设备掩码与偏移掩码分别保留高八位和低五十六位。
constexpr auto DEVICE_ID_MASK =
  ((internal_paddr_t(1) << DEVICE_ID_BITS) - 1) << DEVICE_OFF_BITS;
constexpr auto DEVICE_OFF_MASK =
  std::numeric_limits<u_device_off_t>::max() >> DEVICE_ID_BITS;
// 分段布局改以三十二位为界分离全局段号和偏移。
constexpr auto SEGMENT_ID_MASK =
  ((internal_paddr_t(1) << SEGMENT_ID_BITS) - 1) << SEGMENT_OFF_BITS;
constexpr auto SEGMENT_OFF_MASK =
  (internal_paddr_t(1) << SEGMENT_OFF_BITS) - 1;

// 截掉负数的高位符号扩展，避免覆盖设备标记。
constexpr internal_paddr_t encode_device_off(device_off_t off) {
  return static_cast<internal_paddr_t>(off) & DEVICE_OFF_MASK;
}

// 从低五十六位恢复有符号字节差。
constexpr device_off_t decode_device_off(internal_paddr_t addr) {
  // 若偏移符号位置位，补齐高八位以还原负数。
  if (addr & (1ull << (DEVICE_OFF_BITS - 1))) {
    return static_cast<device_off_t>(addr | DEVICE_ID_MASK);
  } else {
    // 非负偏移只需剥离设备编号。
    return static_cast<device_off_t>(addr & DEVICE_OFF_MASK);
  }
}

struct seg_paddr_t;
struct blk_paddr_t;
struct res_paddr_t;
struct pladdr_t;
// 用设备标签选择地址解释方式，事务内尚未定位的区间也能持有此值。
struct paddr_t {
public:
  // P_ADDR_MAX == P_ADDR_NULL == paddr_t{}
  // 未赋值时使用空地址，设备零的首字节仍是有效位置。
  paddr_t() : paddr_t(DEVICE_ID_MAX, device_off_t(0)) {}

  // 已有全局段号时只需附加段内字节偏移。
  static paddr_t make_seg_paddr(
    segment_id_t seg,
    segment_off_t offset) {
    return paddr_t(seg, offset);
  }

  // 分别给出设备和局部段号时先合成全局段号。
  static paddr_t make_seg_paddr(
    device_id_t device,
    device_segment_id_t seg,
    segment_off_t offset) {
    return paddr_t(segment_id_t(device, seg), offset);
  }

  // 随机块位置直接从设备起点计数，不能混入段号。
  static paddr_t make_blk_paddr(
    device_id_t device,
    device_off_t offset) {
    assert(device_id_to_paddr_type(device) == paddr_types_t::RANDOM_BLOCK);
    return paddr_t(device, offset);
  }

  // 保留编号用于表达事务中间状态或特殊映射。
  static paddr_t make_res_paddr(
    device_id_t device,
    device_off_t offset) {
    assert(device_id_to_paddr_type(device) == paddr_types_t::RESERVED);
    return paddr_t(device, offset);
  }

  // 交换整个编码，使标签和偏移同步转移。
  void swap(paddr_t &other) {
    std::swap(internal_paddr, other.internal_paddr);
  }

  // 所有布局的设备标签都在最高八位。
  device_id_t get_device_id() const {
    return static_cast<device_id_t>(internal_paddr >> DEVICE_OFF_BITS);
  }

  // 按当前布局移动指定字节数，保持设备或段的身份。
  paddr_t add_offset(device_off_t o) const;

  // 由基址决定结果布局，相对地址只贡献有符号位移。
  paddr_t add_relative(paddr_t o) const;

  // 以所在块为基准时只接受块相对位移。
  paddr_t add_block_relative(paddr_t o) const {
    // special version mainly for documentation purposes
    assert(o.is_block_relative());
    return add_relative(o);
  }

  // 记录数据起点确定后，用它解析记录相对地址。
  paddr_t add_record_relative(paddr_t o) const {
    // special version mainly for documentation purposes
    assert(o.is_record_relative());
    return add_relative(o);
  }

  /**
   * maybe_relative_to
   *
   * Helper for the case where an in-memory paddr_t may be
   * either block_relative or absolute (not record_relative).
   *
   * base must be either absolute or record_relative.
   */
  // 读取块内引用时只展开依赖该块位置的地址。
  paddr_t maybe_relative_to(paddr_t base) const {
    // 基址自身不能再依赖另一个块来定位。
    assert(!base.is_block_relative());
    if (is_block_relative()) {
      return base.add_block_relative(*this);
    } else {
      // 绝对地址及其他标记维持原有语义。
      return *this;
    }
  }

  /**
   * block_relative_to
   *
   * Only defined for record_relative paddr_ts.  Yields a
   * block_relative address.
   */
  // 同一记录内两个位置相减可得到不依赖最终落点的块间距离。
  paddr_t block_relative_to(paddr_t rhs) const;

  // To be compatible with laddr_t operator+
  // 加法沿用各布局自己的边界检查。
  paddr_t operator+(device_off_t o) const {
    return add_offset(o);
  }

  // 下列视图借用原地址，调用前须匹配对应的设备类别。
  seg_paddr_t& as_seg_paddr();
  const seg_paddr_t& as_seg_paddr() const;
  blk_paddr_t& as_blk_paddr();
  const blk_paddr_t& as_blk_paddr() const;
  res_paddr_t& as_res_paddr();
  const res_paddr_t& as_res_paddr() const;

  // 延迟标记表示尚待分配最终位置。
  bool is_delayed() const {
    return get_device_id() == DEVICE_ID_DELAYED;
  }
  // 块相对位移必须以包含引用的块为基址。
  bool is_block_relative() const {
    return get_device_id() == DEVICE_ID_BLOCK_RELATIVE;
  }
  // 记录相对位移从本条记录的数据区开始计算。
  bool is_record_relative() const {
    return get_device_id() == DEVICE_ID_RECORD_RELATIVE;
  }
  // 延迟分配虽也使用保留编号，却不能当成相对位移相加。
  bool is_relative() const {
    return is_block_relative() || is_record_relative();
  }
  /// Denotes special null addr
  // 空标记表示尚无地址。
  bool is_null() const {
    return get_device_id() == DEVICE_ID_NULL;
  }
  /// Denotes special zero addr
  // 零填充映射无需读取真实设备块。
  bool is_zero() const {
    return get_device_id() == DEVICE_ID_ZERO;
  }
  /// Denotes the root addr
  // 根块用专用标记与普通数据区间区分。
  bool is_root() const {
    return get_device_id() == DEVICE_ID_ROOT;
  }

  /**
   * is_absolute()
   *
   * indicates whether addr reflects an absolute location
   * which can be found on disk.
   *
   * Note, fake paddrs should work like the absolute ones.
   */
  // 生产路径只把两类真实设备位置视为绝对地址。
  bool is_absolute() const {
#ifdef UNIT_TESTS_BUILT
    return get_addr_type() != paddr_types_t::RESERVED ||
           is_fake();
#else
    return get_addr_type() != paddr_types_t::RESERVED;
#endif
  }

  // 随机块绝对地址可直接取得设备内偏移。
  bool is_absolute_random_block() const {
    return get_addr_type() == paddr_types_t::RANDOM_BLOCK;
  }

  // 分段绝对地址需要拆出段号和段内偏移。
  bool is_absolute_segmented() const {
    return get_addr_type() == paddr_types_t::SEGMENT;
  }

  bool is_fake() const {
    return get_device_id() == DEVICE_ID_FAKE;
  }

  /**
   * is_real_location
   *
   * indicates whether addr reflects a real location (valid in lba) --
   * absolute, record-relative, or delayed.
   */
  // 事务可跟踪尚未落位的区间，因此此判断不能替代设备读写前的绝对地址检查。
  bool is_real_location() const {
    return is_absolute() || is_delayed() || is_record_relative();
  }

  // 默认顺序比较完整编码，包括尚未解析的标签。
  auto operator<=>(const paddr_t &) const = default;

  // 按版本封装完整地址，解码后仍由设备位决定布局。
  DENC(paddr_t, v, p) {
    DENC_START(1, 1, p);
    denc(v.internal_paddr, p);
    DENC_FINISH(p);
  }

  // 构造边界和特殊地址常量时直接给定标签和偏移。
  constexpr static paddr_t create_const(
      device_id_t d_id, device_off_t offset) {
    return paddr_t(d_id, offset, const_construct_t());
  }

protected:
  // 各视图共享这一份编码，修改偏移会改变原地址。
  internal_paddr_t internal_paddr;

private:
  // as seg
  // 先转为无符号低半字，避免段内偏移影响高位段号。
  paddr_t(segment_id_t seg, segment_off_t offset)
    : paddr_t((static_cast<internal_paddr_t>(seg.segment) << SEGMENT_OFF_BITS) |
              static_cast<u_segment_off_t>(offset)) {}

  // as blk or res
  // 设备偏移必须落在有符号五十六位范围且不能套用分段布局。
  paddr_t(device_id_t d_id, device_off_t offset)
    : paddr_t((static_cast<internal_paddr_t>(d_id) << DEVICE_OFF_BITS) |
              encode_device_off(offset)) {
    assert(offset >= DEVICE_OFF_MIN);
    assert(offset <= DEVICE_OFF_MAX);
    assert(!is_absolute_segmented());
  }

  // 从已有编码恢复时按标签检查位置约束。
  paddr_t(internal_paddr_t val);

  struct const_construct_t {};
  constexpr paddr_t(device_id_t d_id, device_off_t offset, const_construct_t)
    : internal_paddr((static_cast<internal_paddr_t>(d_id) << DEVICE_OFF_BITS) |
                     static_cast<u_device_off_t>(offset)) {}

  // 用统一的编号分界解释所有地址视图。
  paddr_types_t get_addr_type() const {
    return device_id_to_paddr_type(get_device_id());
  }

  friend struct paddr_le_t;
  friend struct pladdr_le_t;

};

std::ostream &operator<<(std::ostream &out, const paddr_t &rhs);

// 分段视图只借用地址，避免把视图复制成独立状态。
struct seg_paddr_t : public paddr_t {
  seg_paddr_t(const seg_paddr_t&) = delete;
  seg_paddr_t(seg_paddr_t&) = delete;
  seg_paddr_t& operator=(const seg_paddr_t&) = delete;
  seg_paddr_t& operator=(seg_paddr_t&) = delete;

  // 高半字包含设备编号和局部段号。
  segment_id_t get_segment_id() const {
    return segment_id_t(static_cast<internal_segment_id_t>(
           internal_paddr >> SEGMENT_OFF_BITS));
  }

  // 低半字给出从段首开始的字节数。
  segment_off_t get_segment_off() const {
    return segment_off_t(internal_paddr & SEGMENT_OFF_MASK);
  }

  // 改写非负偏移前保留高半字中的完整段号。
  void set_segment_off(segment_off_t off) {
    assert(off >= 0);
    internal_paddr = (internal_paddr & SEGMENT_ID_MASK);
    internal_paddr |= static_cast<u_segment_off_t>(off);
  }

  // 先用较宽类型计算新位置，检查可表示范围后再缩窄，跨段由上层处理。
  paddr_t add_offset(device_off_t o) const {
    device_off_t off = get_segment_off() + o;
    assert(off >= 0);
    assert(off <= SEGMENT_OFF_MAX);
    return paddr_t::make_seg_paddr(
        get_segment_id(), static_cast<segment_off_t>(off));
  }
};

// 随机块视图按整个设备的字节空间寻址。
struct blk_paddr_t : public paddr_t {
  blk_paddr_t(const blk_paddr_t&) = delete;
  blk_paddr_t(blk_paddr_t&) = delete;
  blk_paddr_t& operator=(const blk_paddr_t&) = delete;
  blk_paddr_t& operator=(blk_paddr_t&) = delete;

  // 去掉设备标签后还原设备内位置。
  device_off_t get_device_off() const {
    return decode_device_off(internal_paddr);
  }

  // 绝对位置不得为负，替换低位时保留原设备。
  void set_device_off(device_off_t off) {
    assert(off >= 0);
    assert(off <= DEVICE_OFF_MAX);
    internal_paddr = (internal_paddr & DEVICE_ID_MASK);
    internal_paddr |= encode_device_off(off);
  }

  // 位移可以为负，结果仍通过随机块地址构造路径检查。
  paddr_t add_offset(device_off_t o) const {
    assert(o >= DEVICE_OFF_MIN);
    assert(o <= DEVICE_OFF_MAX);
    auto off = get_device_off() + o;
    return paddr_t::make_blk_paddr(get_device_id(), off);
  }
};

// 特殊地址复用设备偏移布局，允许用负数指向较早的块。
struct res_paddr_t : public paddr_t {
  res_paddr_t(const res_paddr_t&) = delete;
  res_paddr_t(res_paddr_t&) = delete;
  res_paddr_t& operator=(const res_paddr_t&) = delete;
  res_paddr_t& operator=(res_paddr_t&) = delete;

  // 相对引用需要保留位移的正负方向。
  device_off_t get_device_off() const {
    return decode_device_off(internal_paddr);
  }

  // 只有携带偏移的标记才可原地更新，且不得溢入标签位。
  void set_device_off(device_off_t off) {
    assert(has_device_off(get_device_id()));
    assert(off >= DEVICE_OFF_MIN);
    assert(off <= DEVICE_OFF_MAX);
    internal_paddr = (internal_paddr & DEVICE_ID_MASK);
    internal_paddr |= encode_device_off(off);
  }

  // 平移后保留原标记，等待相应基址确定再解析。
  paddr_t add_offset(device_off_t o) const {
    assert(has_device_off(get_device_id()));
    assert(o >= DEVICE_OFF_MIN);
    assert(o <= DEVICE_OFF_MAX);
    auto off = get_device_off() + o;
    return paddr_t::make_res_paddr(get_device_id(), off);
  }

  // 两个记录相对位置须来自同一记录，才能抵消共同基址。
  paddr_t block_relative_to(const res_paddr_t &rhs) const {
    assert(rhs.is_record_relative() && is_record_relative());
    auto off = get_device_off() - rhs.get_device_off();
    // 差值改用块相对标记，后续按块起点还原。
    return paddr_t::make_res_paddr(DEVICE_ID_BLOCK_RELATIVE, off);
  }
};

// 地址排序上界兼作空地址，零填充和根块另有专用编码。
constexpr paddr_t P_ADDR_MIN = paddr_t::create_const(0, 0);
// P_ADDR_MAX == P_ADDR_NULL == paddr_t{}
constexpr paddr_t P_ADDR_MAX = paddr_t::create_const(DEVICE_ID_MAX, 0);
constexpr paddr_t P_ADDR_NULL = P_ADDR_MAX;
constexpr paddr_t P_ADDR_ZERO = paddr_t::create_const(DEVICE_ID_ZERO, 0);
constexpr paddr_t P_ADDR_ROOT = paddr_t::create_const(DEVICE_ID_ROOT, 0);

// 记录内的新区间先用数据区相对位置标识。
inline paddr_t make_record_relative_paddr(device_off_t off) {
  return paddr_t::make_res_paddr(DEVICE_ID_RECORD_RELATIVE, off);
}
// 块内引用可用带符号的块间字节差表示。
inline paddr_t make_block_relative_paddr(device_off_t off) {
  return paddr_t::make_res_paddr(DEVICE_ID_BLOCK_RELATIVE, off);
}
inline paddr_t make_fake_paddr(device_off_t off) {
  return paddr_t::make_res_paddr(DEVICE_ID_FAKE, off);
}
// 延迟分配期间用临时偏移区分多个待定位区间。
inline paddr_t make_delayed_temp_paddr(device_off_t off) {
  return paddr_t::make_res_paddr(DEVICE_ID_DELAYED, off);
}

// 读取段号前确认低位按分段布局编码。
inline const seg_paddr_t& paddr_t::as_seg_paddr() const {
  assert(is_absolute_segmented());
  return *static_cast<const seg_paddr_t*>(this);
}

// 修改段内偏移前排除其他布局。
inline seg_paddr_t& paddr_t::as_seg_paddr() {
  assert(is_absolute_segmented());
  return *static_cast<seg_paddr_t*>(this);
}

// 读取整盘偏移前确认是随机块设备。
inline const blk_paddr_t& paddr_t::as_blk_paddr() const {
  assert(is_absolute_random_block());
  return *static_cast<const blk_paddr_t*>(this);
}

// 可写随机块视图直接操作原地址的低五十六位。
inline blk_paddr_t& paddr_t::as_blk_paddr() {
  assert(is_absolute_random_block());
  return *static_cast<blk_paddr_t*>(this);
}

// 读取特殊位移前排除真实设备编号。
inline const res_paddr_t& paddr_t::as_res_paddr() const {
  assert(get_addr_type() == paddr_types_t::RESERVED);
  return *static_cast<const res_paddr_t*>(this);
}

// 取得可写保留视图后仍须按标记判断能否携带偏移。
inline res_paddr_t& paddr_t::as_res_paddr() {
  assert(get_addr_type() == paddr_types_t::RESERVED);
  return *static_cast<res_paddr_t*>(this);
}

// 调试构建检查真实位置非负以及无偏移标记的低位为零。
inline paddr_t::paddr_t(internal_paddr_t val) : internal_paddr(val) {
#ifndef NDEBUG
  auto type = get_addr_type();
  if (type == paddr_types_t::SEGMENT) {
    assert(as_seg_paddr().get_segment_off() >= 0);
  } else if (type == paddr_types_t::RANDOM_BLOCK) {
    assert(as_blk_paddr().get_device_off() >= 0);
  } else {
    assert(type == paddr_types_t::RESERVED);
    if (!has_device_off(get_device_id())) {
      assert(as_res_paddr().get_device_off() == 0);
    }
  }
#endif
}

#define PADDR_OPERATION(a_type, base, func)        \
  if (get_addr_type() == a_type) {                 \
    return static_cast<const base*>(this)->func;   \
  }

// 按标签分派位移计算，未知类别触发断言。
inline paddr_t paddr_t::add_offset(device_off_t o) const {
  PADDR_OPERATION(paddr_types_t::SEGMENT, seg_paddr_t, add_offset(o))
  PADDR_OPERATION(paddr_types_t::RANDOM_BLOCK, blk_paddr_t, add_offset(o))
  PADDR_OPERATION(paddr_types_t::RESERVED, res_paddr_t, add_offset(o))
  ceph_assert(0 == "not supported type");
  return P_ADDR_NULL;
}

// 先提取带符号的相对字节差，再按基址布局相加。
inline paddr_t paddr_t::add_relative(paddr_t o) const {
  assert(o.is_relative());
  auto &res_o = o.as_res_paddr();
  return add_offset(res_o.get_device_off());
}

// 双方都必须能解释为保留地址，具体相对类型由视图继续检查。
inline paddr_t paddr_t::block_relative_to(paddr_t rhs) const {
  return as_res_paddr().block_relative_to(rhs.as_res_paddr());
}

// 磁盘字段固定为小端八字节，默认保存空地址。
struct __attribute__((packed)) paddr_le_t {
  ceph_le64 internal_paddr =
    ceph_le64(P_ADDR_NULL.internal_paddr);

  using orig_type = paddr_t;

  paddr_le_t() = default;
  // 写出时连同设备标签一起转换字节序。
  paddr_le_t(const paddr_t &addr) : internal_paddr(ceph_le64(addr.internal_paddr)) {}

  // 读出后回到按标签解释的内存地址。
  operator paddr_t() const {
    return paddr_t{internal_paddr};
  }
};

// 对象内部地址以三十二位表示，最大值留作空地址。
using objaddr_t = uint32_t;
constexpr objaddr_t OBJ_ADDR_MAX = std::numeric_limits<objaddr_t>::max();
constexpr objaddr_t OBJ_ADDR_NULL = OBJ_ADDR_MAX;

// 放置提示表达预期更新频率，内部搬迁另用重写提示。
enum class placement_hint_t {
  HOT = 0,   // The default user hint that expects mutations or retirement
  COLD,      // Expect no mutations and no retirement in the near future
  REWRITE,   // Hint for the internal rewrites
  NUM_HINTS  // Constant for number of hints or as NULL
};

constexpr auto PLACEMENT_HINT_NULL = placement_hint_t::NUM_HINTS;

std::ostream& operator<<(std::ostream& out, placement_hint_t h);

// 介质类型描述设备特性，实际空间管理方式由后端类型单独指定。
enum class device_type_t : uint8_t {
  NONE = 0,
  HDD,
  SSD,
  ZBD,            // ZNS SSD or SMR HDD
  EPHEMERAL_COLD,
  EPHEMERAL_MAIN,
  NUM_TYPES
};

std::ostream& operator<<(std::ostream& out, device_type_t t);

// 查询该介质是否允许推迟物理地址分配。
bool can_delay_allocation(device_type_t type);
// 未识别的介质名返回未指定类型。
device_type_t string_to_device_type(std::string type);

// 分段后端以段管理空间，随机块后端按设备内块位置寻址。
enum class backend_type_t : uint8_t {
  NONE,
  SEGMENTED,    // SegmentManager: BlockSegmentManager, ZBDSegmentManager
  RANDOM_BLOCK  // RBMDevice:      NVMeBlockDevice, RotationalDevice
};

std::ostream& operator<<(std::ostream& out, backend_type_t);

// 当前有效介质在此都默认分段，SeaStore 启动时另读缓存设备和数据设备的后端配置。
constexpr backend_type_t get_default_backend_of_device(device_type_t dtype) {
  assert(dtype != device_type_t::NONE &&
        dtype != device_type_t::NUM_TYPES);
  if (dtype >= device_type_t::HDD &&
      dtype <= device_type_t::EPHEMERAL_MAIN) {
    return backend_type_t::SEGMENTED;
  } else {
    return backend_type_t::RANDOM_BLOCK;
  }
}

// 只接受两种明确的后端名称，非法配置会终止进程。
backend_type_t string_to_backend_type(const std::string &str);

/**
 * Monotonically increasing identifier for the location of a
 * journal_record.
 */
// JOURNAL_SEQ_NULL == JOURNAL_SEQ_MAX == journal_seq_t{}
// 用轮次和轮内位置共同标识日志进度，跨段复用或环形回绕后仍可排序。
struct journal_seq_t {
  // 分段日志使用段序号，环形日志使用回绕轮次。
  segment_seq_t segment_seq = NULL_SEG_SEQ;
  // 实际日志位置带设备地址，裁剪计算还可生成只用于比较的偏移。
  paddr_t offset = P_ADDR_NULL;

  // 交换进度时轮次和位置必须成对移动。
  void swap(journal_seq_t &other) {
    std::swap(segment_seq, other.segment_seq);
    std::swap(offset, other.offset);
  }

  // produces a pseudo journal_seq_t relative to this by offset
  // 在指定滚动区间内按字节平移，回退到日志起点之前时取最小值。
  journal_seq_t add_offset(
      backend_type_t type,
      device_off_t off,
      device_off_t roll_start,
      device_off_t roll_size) const;

  // 两个绝对日志位置按同一滚动长度计算带符号的字节差。
  device_off_t relative_to(
      backend_type_t type,
      const journal_seq_t& r,
      device_off_t roll_start,
      device_off_t roll_size) const;

  // 同时持久化轮次与位置，单凭物理偏移无法识别回绕。
  DENC(journal_seq_t, v, p) {
    DENC_START(1, 1, p);
    denc(v.segment_seq, p);
    denc(v.offset, p);
    DENC_FINISH(p);
  }

  // 所有关系运算都采用日志次序，不能直接按物理地址排序。
  bool operator==(const journal_seq_t &o) const { return cmp(o) == 0; }
  bool operator!=(const journal_seq_t &o) const { return cmp(o) != 0; }
  bool operator<(const journal_seq_t &o) const { return cmp(o) < 0; }
  bool operator<=(const journal_seq_t &o) const { return cmp(o) <= 0; }
  bool operator>(const journal_seq_t &o) const { return cmp(o) > 0; }
  bool operator>=(const journal_seq_t &o) const { return cmp(o) >= 0; }

private:
  // 先比较轮次，仅同轮位置需要拆解地址。
  int cmp(const journal_seq_t &other) const {
    if (segment_seq > other.segment_seq) {
      return 1;
    } else if (segment_seq < other.segment_seq) {
      return -1;
    }
    using ret_t = std::pair<device_off_t, segment_id_t>;
    // 统一生成以轮内偏移为首项的比较键。
    auto to_pair = [](const paddr_t &addr) -> ret_t {
      // 分段位置在偏移相同时再用全局段号区分。
      if (addr.is_absolute_segmented()) {
	auto &seg_addr = addr.as_seg_paddr();
	return ret_t(seg_addr.get_segment_off(), seg_addr.get_segment_id());
      } else if (addr.is_absolute_random_block()) {
	// 随机块位置取设备内偏移，第二项固定为最大段号。
	auto &blk_addr = addr.as_blk_paddr();
	return ret_t(blk_addr.get_device_off(), MAX_SEG_ID);
      } else {
        // 裁剪目标只有偏移，用最大段号使其排序不早于同偏移的分段位置。
        auto &res_addr = addr.as_res_paddr();
        return ret_t(res_addr.get_device_off(), MAX_SEG_ID);
      }
    };
    // 两侧先各自转换，允许实际位置与计算出的裁剪目标比较。
    auto left = to_pair(offset);
    auto right = to_pair(other.offset);
    if (left > right) {
      return 1;
    } else if (left < right) {
      return -1;
    } else {
      return 0;
    }
  }
};

std::ostream &operator<<(std::ostream &out, const journal_seq_t &seq);

// 最早位置用于限制回退范围，最大位置兼作尚无日志位置的标记。
constexpr journal_seq_t JOURNAL_SEQ_MIN{
  0,
  P_ADDR_MIN
};
constexpr journal_seq_t JOURNAL_SEQ_MAX{
  MAX_SEG_SEQ,
  P_ADDR_MAX
};
// JOURNAL_SEQ_NULL == JOURNAL_SEQ_MAX == journal_seq_t{}
constexpr journal_seq_t JOURNAL_SEQ_NULL = JOURNAL_SEQ_MAX;

// logical offset between two laddr_t
// 逻辑位移以字节计，可表达不满一个逻辑单元的请求。
using loffset_t = uint64_t;

// logical offset within an extent
// 单个区间的字节数用三十二位表示。
using extent_len_t = uint32_t;
constexpr extent_len_t EXTENT_LEN_MAX =
  std::numeric_limits<extent_len_t>::max();

// 持久化长度字段按小端保存。
using extent_len_le_t = ceph_le32;
inline extent_len_le_t init_extent_len_le(extent_len_t len) {
  return ceph_le32(len);
}

// 局部对象号在分片、池及哈希相同的对象之间消歧。
using local_object_id_t = uint32_t;
// LOCAL_OBJECT_ID_ZERO is reserved for SeastoreNodeExtent
// 零留给对象节点，内存中的空编号使用全一值。
constexpr local_object_id_t LOCAL_OBJECT_ID_ZERO = 0;
constexpr local_object_id_t LOCAL_OBJECT_ID_NULL =
    std::numeric_limits<uint32_t>::max();
using local_object_id_le_t = ceph_le32;

// 同一对象的不同克隆通过局部克隆号区分。
using local_clone_id_t = uint32_t;
constexpr local_clone_id_t LOCAL_CLONE_ID_NULL =
    std::numeric_limits<uint32_t>::max();
using local_clone_id_le_t = ceph_le32;

// 分片和池接口保留有符号语义，实际地址只保存其低位。
using laddr_shard_t = int8_t;
using laddr_pool_t = int64_t;
// Note: this is the reversed version of the object hash
// 分布哈希以反转后的位序进入地址键。
using laddr_crush_hash_t = uint32_t;

// 块号以逻辑单元计，不能直接当成字节偏移。
using laddr_block_offset_t = uint32_t;
constexpr laddr_block_offset_t LADDR_BLOCK_OFFSET_NULL =
    std::numeric_limits<uint32_t>::max();
using laddr_block_offset_le_t = ceph_le32;

// refer to doc/dev/crimson/seastore_laddr.rst
// 逻辑地址把对象身份和对象内位置压入一百二十八位，供映射树排序。
class laddr_t {
public:
#if defined (__SIZEOF_INT128__) && !SEASTORE_LADDR_USE_BOOST_U128
  // The other components must be compatible with boost version laddr_t.
  using Unsigned = unsigned __int128;
#else
  using Unsigned = boost::multiprecision::uint128_t;
#endif

  static_assert(
    std::numeric_limits<Unsigned>::is_specialized,
    "numeric_limits not specialized for the underlying int128 type, "
    "set RAW_VALUE_MAX manually");

  // 全一编码作为逻辑地址上界及空值。
  static constexpr Unsigned RAW_VALUE_MAX =
      std::numeric_limits<Unsigned>::max();

  // 默认地址尚未指向任何已分配区间。
  constexpr laddr_t() : laddr_t(RAW_VALUE_MAX) {}
  laddr_t(const laddr_t &) noexcept = default;
  laddr_t(laddr_t &&) noexcept = default;
  laddr_t &operator=(const laddr_t &) noexcept = default;
  laddr_t &operator=(laddr_t &&) noexcept = default;

  // laddr_t is block aligned, one logical address represents one 4KiB block in disk
  // 最低一位代表四千零九十六字节，掩码用于拆出未对齐余量。
  static constexpr unsigned UNIT_SHIFT = 12;
  static constexpr unsigned UNIT_SIZE = 1 << UNIT_SHIFT; // 4096
  static constexpr unsigned UNIT_MASK = UNIT_SIZE - 1;

  // This factory is only used in nbd driver and test cases.
  // Cast the byte offset to valid rados object extents format.
  // 块设备入口把对齐的线性字节位置映射为对象格式的逻辑键。
  static laddr_t from_byte_offset(loffset_t value) {
    assert((value & UNIT_MASK) == 0);
    // make value block aligned.
    value >>= UNIT_SHIFT;
    laddr_t addr;
    // set block offset directly.
    // 低位直接作为对象内块号，高位跨过克隆号和对象号写入哈希字段。
    addr.value = value & layout::BlockOffsetSpec::MASK;
    // move the remaining bits to reversed hash field.
    // 12(UNIT_SHIFT) + 27(block offset) + 32(reversed hash) = 71 > 64
    // the rest bits won't overflow
    addr.value |= Unsigned(value >> layout::BlockOffsetSpec::length)
      << (layout::ObjectContentSpec::length + layout::LocalObjectIdSpec::length);
    // don't use LOCAL_OBJECT_ID_ZERO, as it is for onode extents.
    // 固定使用非零对象号，避免与对象节点地址混淆。
    addr.set_local_object_id(1);
    assert(addr.is_object_address());
    return addr;
  }

  // 原始值已经是完整位域编码，无需再换算字节。
  static constexpr laddr_t from_raw_uint(Unsigned v) {
    return laddr_t(v);
  }

  // Return wheter this address belongs to global metadata(RootMetaBlock
  // or CollectionNode).
  // Always ignore the upgrade bit.
  // 全局元数据要求对象信息字段全零，内容字段可用于选址。
  bool is_global_address() const {
    return (value & layout::ObjectInfoSpec::MASK) == 0;
  }

  // Return wheter this address belongs to SeastoreNodeExtent
  // Always ignore the upgrade bit.
  // 这里只检查局部对象号，因而全局地址也满足此条件。
  bool is_onode_extent_address() const {
    return get_local_object_id() == LOCAL_OBJECT_ID_ZERO;
  }

  // Return wheter this address belongs to a rados object.
  // Always ignore the upgrade bit.
  // 普通对象须排除全局、对象节点和对象信息全一的保留组合。
  bool is_object_address() const {
    return !is_global_address()
	&& !is_onode_extent_address()
	&& get_object_info() != layout::ObjectInfoSpec::MAX;
  }

  // Upgrade bit with object info bits
  // 清空克隆和内容位置，得到整个对象地址范围的起点。
  laddr_t get_object_prefix() const {
    auto ret = *this;
    ret.value &= layout::OBJECT_PREFIX_MASK;
    return ret;
  }

  // Object prefix with local_clone_id
  // 保留克隆号，清掉内容类别和块号。
  laddr_t get_clone_prefix() const {
    auto ret = *this;
    ret.value &= layout::CLONE_PREFIX_MASK;
    return ret;
  }

  // 保留当前数据或元数据标志，只清空块号。
  laddr_t get_metadata_prefix() const {
    auto ret = *this;
    ret.value &= layout::MD_PREFIX_MASK;
    return ret;
  }

  // 提取对象身份字段，不含升级标志和对象内容。
  Unsigned get_object_info() const {
    return layout::ObjectInfoSpec::get<Unsigned>(value);
  }

  // 读取缩窄后的分片号时按字段宽度恢复符号。
  laddr_shard_t get_shard() const {
    return layout::ShardSpec::get<laddr_shard_t>(value);
  }
  // 写入只保留分片字段可容纳的低位。
  void set_shard(laddr_shard_t shard) {
    layout::ShardSpec::set(value, static_cast<Unsigned>(shard));
  }
  // Shard has similar problems as pool.
  // 比对实际存储的分片位，避免符号扩展影响匹配。
  bool match_shard_bits(laddr_shard_t shard) const {
    // The most significant bit of laddr_shard_t will be discarded if it is casted
    // from boost::multiprecision::uint128_t directly, so that we cast it to
    // uint8_t.
    auto unsigned_shard = static_cast<uint8_t>(shard);
    return (unsigned_shard & layout::ShardSpec::MAX)
	== layout::ShardSpec::get<uint8_t>(value);
  }

  // 池字段按有符号值读出，高位已在写入时截断。
  laddr_pool_t get_pool() const {
    return layout::PoolSpec::get<laddr_pool_t>(value);
  }
  // 只替换池字段，保留分片和哈希。
  void set_pool(laddr_pool_t pool) {
    layout::PoolSpec::set(value, static_cast<Unsigned>(pool));
  }
  // The pool field uses 12 bits, so we cann't figure out the real
  // pool id is -1 or 4095. If their bits match, the pool ids match.
  // 用池号低十二位核对编码，匹配并不能证明完整池号相等。
  bool match_pool_bits(laddr_pool_t pool) const {
    auto unsigned_pool = static_cast<uint64_t>(pool);
    return (unsigned_pool & layout::PoolSpec::MAX)
	== layout::PoolSpec::get<uint64_t>(value);
  }

  // 哈希字段已按反转位序保存，读取无须再次反转。
  laddr_crush_hash_t get_reversed_hash() const {
    return layout::ReversedHashSpec::get<laddr_crush_hash_t>(value);
  }
  // 调用者提供反转后的哈希值。
  void set_reversed_hash(laddr_crush_hash_t hash) {
    return layout::ReversedHashSpec::set(value, hash);
  }

  // 对象内容同时包含克隆号、类别位和块号。
  Unsigned get_object_content() const {
    return layout::ObjectContentSpec::get<Unsigned>(value);
  }
  // 整体改写低位内容时保持对象身份不变。
  void set_object_content(Unsigned v) {
    layout::ObjectContentSpec::set(value, v);
  }
  // 在副本中替换内容，原地址仍可用于边界比较。
  laddr_t with_object_content(Unsigned v) const {
    auto ret = *this;
    ret.set_object_content(v);
    return ret;
  }

  // 取出同一分布前缀内的对象编号。
  local_object_id_t get_local_object_id() const {
    return layout::LocalObjectIdSpec::get<local_object_id_t>(value);
  }
  // 重选对象号时其余字段保持原值。
  void set_local_object_id(local_object_id_t id) {
    layout::LocalObjectIdSpec::set(value, id);
  }
  // 返回替换对象号后的副本，便于构造搜索边界。
  laddr_t with_local_object_id(local_object_id_t id) const {
    auto ret = *this;
    ret.set_local_object_id(id);
    return ret;
  }

  // 类别位置位表示元数据区域。
  bool is_metadata() const {
    return layout::MetadataFlagSpec::get<bool>(value);
  }
  // 切换内容类别时保留克隆号和块偏移。
  void set_metadata(bool md) {
    layout::MetadataFlagSpec::set(value, md);
  }
  // 在相同克隆的元数据区生成对应位置。
  laddr_t with_metadata() const {
    auto ret = *this;
    ret.set_metadata(true);
    return ret;
  }
  // 清除类别位以返回数据区的对应位置。
  laddr_t without_metadata() const {
    auto ret = *this;
    ret.set_metadata(false);
    return ret;
  }

  // 从内容字段的高位提取局部克隆编号。
  local_clone_id_t get_local_clone_id() const {
    return layout::LocalCloneIdSpec::get<local_clone_id_t>(value);
  }
  // 更新克隆号不会改变对象身份和块位置。
  void set_local_clone_id(local_clone_id_t id) {
    layout::LocalCloneIdSpec::set(value, id);
  }
  // 间接映射可由原键替换克隆号还原目标逻辑地址。
  laddr_t with_local_clone_id(local_clone_id_t id) const {
    auto ret = *this;
    ret.set_local_clone_id(id);
    return ret;
  }

  // The result is related to clone prefix
  // 把编码块号左移十二位，返回对象内字节位置。
  loffset_t get_offset_bytes() const {
    return layout::BlockOffsetSpec::get<loffset_t>(value) << UNIT_SHIFT;
  }
  // 按逻辑单元取值时直接使用低位块号。
  laddr_block_offset_t get_offset_blocks() const {
    return layout::BlockOffsetSpec::get<laddr_block_offset_t>(value);
  }
  // 只有整逻辑单元的字节偏移才能无损转换为块号。
  void set_offset_by_bytes(loffset_t offset) {
    assert(p2align(uint64_t(offset), uint64_t(UNIT_SIZE)) == offset);
    offset >>= UNIT_SHIFT;
    layout::BlockOffsetSpec::set(value, offset);
  }
  // 输入已经按块计数，直接写入对应位域。
  void set_offset_by_blocks(laddr_block_offset_t offset) {
    layout::BlockOffsetSpec::set(value, offset);
  }
  // 以字节指定副本的新位置，沿用对齐检查。
  laddr_t with_offset_by_bytes(loffset_t offset) const {
    auto ret = *this;
    ret.set_offset_by_bytes(offset);
    return ret;
  }
  // 以块号指定副本的新位置，保留前缀。
  laddr_t with_offset_by_blocks(laddr_block_offset_t offset) const {
    auto ret = *this;
    ret.set_offset_by_blocks(offset);
    return ret;
  }

  /// laddr_t works like primitive integer type, encode/decode it manually
  // 固定先写低半字再写高半字，避免依赖本机宽整数布局。
  void encode(::ceph::buffer::list::contiguous_appender& p) const {
    auto lo = get_low64();
    auto hi = get_high64();
    denc(lo, p);
    denc(hi, p);
  }
  // 两个六十四位字段共占十六字节。
  void bound_encode(size_t& p) const {
    p += sizeof(uint64_t) * 2;
  }
  // 解码前检查剩余空间，按与写入相同的顺序读出两半。
  void decode(::ceph::buffer::ptr::const_iterator& p) {
    assert(static_cast<std::size_t>(p.get_end() - p.get_pos()) >= sizeof(uint64_t) * 2);
    uint64_t lo = 0, hi = 0;
    denc(lo, p);
    denc(hi, p);
    // 先扩展到完整宽度再左移，保留高半字全部位。
    value = Unsigned(lo) | (Unsigned(hi) << 64);
  }

  // laddr_offset_t contains one base laddr and one block not aligned
  // offset(< laddr_t::UNIT_SIZE). It is the return type of plus/minus
  // overloads for laddr_t and loffset_t.
  // 把任意字节位置拆成对齐的逻辑键和单元内余量。
  struct laddr_offset_t {
    // 单独给出基址表示恰好落在单元起点。
    explicit laddr_offset_t(laddr_t base)
	: base(base.value), offset(0) {}
    // 显式余量必须小于一个逻辑单元，跨单元部分应先并入基址。
    laddr_offset_t(laddr_t base, extent_len_t offset)
	: base(base.value), offset(offset) {
      assert(offset < laddr_t::UNIT_SIZE);
    }

    // 按指定字节粒度向上取整，用于计算覆盖请求的右边界。
    laddr_t get_roundup_laddr(size_t alignment) const {
      ceph_assert(alignment % laddr_t::UNIT_SIZE == 0);
      Unsigned align_shift = alignment >> laddr_t::UNIT_SHIFT;
      // 没有余量时已对齐的基址可以原样返回。
      if (offset == 0) {
	return laddr_t(p2roundup(base, align_shift));
      } else {
	assert(offset < laddr_t::UNIT_SIZE);
	// 只要有剩余字节就必须覆盖当前单元，先加一再对齐。
	return laddr_t(p2roundup(base + 1, align_shift));
      }
    }
    // 向下取整只需对齐基址，单元内余量直接舍去。
    laddr_t get_aligned_laddr(size_t alignment) const {
      ceph_assert(alignment % laddr_t::UNIT_SIZE == 0);
      Unsigned align_shift = alignment >> laddr_t::UNIT_SHIFT;
      return laddr_t(p2align(base, align_shift));
    }
    // 只取所在单元的逻辑键，允许丢弃余量。
    laddr_t get_laddr() const {
      return laddr_t{base};
    }
    // 返回从单元起点算起的字节数。
    extent_len_t get_offset() const {
      assert(offset < laddr_t::UNIT_SIZE);
      return offset;
    }
    // 余量非零说明无法直接用逻辑键精确表示。
    bool has_offset() const {
      return offset != 0;
    }
    // 同时要求单元内余量为零且基址满足更大的对齐粒度。
    bool is_aligned(size_t alignment) const {
      assert(alignment % laddr_t::UNIT_SIZE == 0);
      return !has_offset() &&
	base % (alignment >> UNIT_SHIFT) == 0;
    }
    // 需要无损转换的调用点在此拒绝未对齐位置。
    laddr_t checked_to_laddr() const {
      assert(offset == 0);
      return laddr_t(base);
    }

    // 计算到对齐逻辑键的绝对字节距离，结果宽度由调用者指定。
    template<std::unsigned_integral U>
    U get_byte_distance(const laddr_t &l) const {
      assert(offset < UNIT_SIZE);
      // 当前基址在后时，余量会增加距离。
      if (base >= l.value) {
	Unsigned udiff = base - l.value;
	// 块数换算字节前先验证左移不会溢出目标类型。
	assert(udiff <= (std::numeric_limits<U>::max() >> UNIT_SHIFT));
	return (static_cast<U>(udiff) << UNIT_SHIFT) + offset;
      } else { // base < l.value
	// 当前基址在前时，余量使两端更接近。
	Unsigned udiff = l.value - base;
	assert(udiff <= (std::numeric_limits<U>::max() >> UNIT_SHIFT));
	return (static_cast<U>(udiff) << UNIT_SHIFT) - offset;
      }
    }

    // 两个非对齐位置先排序，确保按较晚位置减较早位置计算。
    template<std::unsigned_integral U>
    U get_byte_distance(const laddr_offset_t &l) const {
      assert(offset < UNIT_SIZE);
      // 先换算基址差，再分别加上终点余量和扣除起点余量。
      if (*this >= l) {
	Unsigned udiff = base - l.base;
	assert(udiff <= (std::numeric_limits<U>::max() >> UNIT_SHIFT));
	return ((static_cast<U>(udiff) << UNIT_SHIFT) + offset) - l.offset;
      } else { // *this < l
	// 对端位置更晚时交换减法方向，结果仍为非负距离。
	Unsigned udiff = l.base - base;
	assert(udiff <= (std::numeric_limits<U>::max() >> UNIT_SHIFT));
	return ((static_cast<U>(udiff) << UNIT_SHIFT) + l.offset) - offset;
      }
    }

    // 比较位置时基址和单元内余量都参与判断。
    friend bool operator==(const laddr_offset_t&, const laddr_offset_t&) = default;
    friend std::strong_ordering operator<=>(
      const laddr_offset_t& l, const laddr_offset_t& r) {
      assert(l.offset < laddr_t::UNIT_SIZE);
      assert(r.offset < laddr_t::UNIT_SIZE);
      // boost uint128 doesn't support three way compare operator,
      // we need to implement it manually.
      // 仅当两个位置同属一个单元时才需要比较余量。
      if (l.base == r.base) {
	return l.offset <=> r.offset;
      } else {
	// use laddr_t <=> laddr_t
	return laddr_t(l.base) <=> laddr_t(r.base);
      }
    }
    friend std::ostream &operator<<(std::ostream&, const laddr_offset_t&);
    // 合并已有余量和新增字节数，交给逻辑键加法处理进位。
    friend laddr_offset_t operator+(const laddr_offset_t &laddr_offset,
				    const loffset_t &offset) {
      // laddr_offset_t could access (laddr_t + loffset_t) overload.
      return laddr_offset.get_laddr() + (laddr_offset.get_offset() + offset);
    }
    // 交换操作数仍按字节位移计算。
    friend laddr_offset_t operator+(const loffset_t &offset,
				    const laddr_offset_t &loffset) {
      return loffset + offset;
    }

    // 减法优先消耗当前单元内的余量。
    friend laddr_offset_t operator-(const laddr_offset_t &laddr_offset,
				    const loffset_t &offset) {
      // 余量足够时基址保持不动。
      if (laddr_offset.get_offset() >= offset) {
	return laddr_offset_t(
	  laddr_offset.get_laddr(),
	  laddr_offset.get_offset() - offset);
      } else {
	// laddr_offset_t could access (laddr_t - loffset_t) overload.
	// 跨单元时只把余量不足的部分交给基址减法。
	return laddr_offset.get_laddr()
	    - (offset - laddr_offset.get_offset());
      }
    }

    friend class laddr_t;
  private:
    // use Unsigned here to avoid incomplete type of laddr_t
    // 基址保存逻辑键的原始编码，单位为逻辑块。
    Unsigned base;
    // 余量按字节保存，始终小于一个逻辑块。
    extent_len_t offset;
  };

  // 计算对齐起点与任意字节位置之间的绝对距离。
  template<std::unsigned_integral U>
  U get_byte_distance(const laddr_offset_t &l) const {
    // 对端位于当前基址之后时计入末尾余量。
    if (value <= l.base) {
      Unsigned udiff = l.base - value;
      assert(udiff <= (std::numeric_limits<U>::max() >> UNIT_SHIFT));
      return (static_cast<U>(udiff) << UNIT_SHIFT) + l.offset;
    } else { // value > l.base
      // 对端基址更小时从整块距离中扣除其余量。
      Unsigned udiff = value - l.base;
      assert(udiff <= (std::numeric_limits<U>::max() >> UNIT_SHIFT));
      return (static_cast<U>(udiff) << UNIT_SHIFT) - l.offset;
    }
  }

  // 两个对齐键先用宽整数求块数差，确认范围后再转字节。
  template<std::unsigned_integral U>
  U get_byte_distance(const laddr_t &l) const {
    Unsigned diff = value > l.value
	? value - l.value
	: l.value - value;
    assert(diff <= (std::numeric_limits<U>::max() >> UNIT_SHIFT));
    return static_cast<U>(diff) << UNIT_SHIFT;
  }

  friend std::ostream &operator<<(std::ostream &, const laddr_t &);
  friend struct fmt::formatter<laddr_t>;
  // 完整编码相等即可判定两个对齐键相同。
  friend bool operator==(const laddr_t&, const laddr_t&) = default;
  // 混合比较还要求另一端恰在单元起点。
  friend bool operator==(const laddr_t &laddr,
			 const laddr_offset_t &laddr_offset) {
    return laddr == laddr_offset.get_laddr()
	&& 0 == laddr_offset.get_offset();
  }
  // 反向比较同样不能忽略非零余量。
  friend bool operator==(const laddr_offset_t &laddr_offset,
			 const laddr_t &laddr) {
    return laddr_offset.get_laddr() == laddr
	&& laddr_offset.get_offset() == 0;
  }
  // 按无符号编码排序，使共享高位前缀的区间相邻。
  friend std::strong_ordering operator<=>(const laddr_t& l, const laddr_t& r) {
    // boost::multiprecision::uint128_t doesn't support three ways operator,
    // so we need to implement it manually.
    if (l.value < r.value) {
      return std::strong_ordering::less;
    } else if (l.value == r.value) {
      return std::strong_ordering::equal;
    } else {
      return std::strong_ordering::greater;
    }
  }
  // 把对齐键视为零余量位置后统一比较。
  friend auto operator<=>(const laddr_t &laddr,
			  const laddr_offset_t &laddr_offset) {
    return laddr_offset_t(laddr, 0) <=> laddr_offset;
  }
  // 右侧对齐键也按同一规则补零。
  friend auto operator<=>(const laddr_offset_t &laddr_offset,
			  const laddr_t &laddr) {
    return laddr_offset <=> laddr_offset_t(laddr, 0);
  }

  // 字节加法把完整单元并入基址，剩余低位随结果返回。
  friend laddr_offset_t operator+(const laddr_t &laddr,
				  const loffset_t &offset) {
    auto base = laddr;
    base.value += offset >> laddr_t::UNIT_SHIFT;
    // 基址变小意味着宽整数加法发生回绕。
    assert(base.value >= laddr.value);
    return laddr_offset_t(base, offset & laddr_t::UNIT_MASK);
  }
  // 允许调用者将字节长度放在加号左侧。
  friend laddr_offset_t operator+(const loffset_t &offset,
				  const laddr_t &laddr) {
    return laddr + offset;
  }

  // 从单元边界后退时先向上取整借出足够的完整单元。
  friend laddr_offset_t operator-(const laddr_t &laddr, loffset_t offset) {
    auto base = laddr;
    auto diff = (offset + laddr_t::UNIT_SIZE - 1) >> laddr_t::UNIT_SHIFT;
    base.value -= diff;
    // 回退后基址不得因下溢反而增大。
    assert(base.value <= laddr.value);
    // 多退的字节成为新单元中的正向余量。
    offset = (diff << laddr_t::UNIT_SHIFT) - offset;
    return laddr_offset_t(base, offset);
  }

  friend struct laddr_le_t;
  friend struct pladdr_le_t;

  // 同时混合高低两半，避免只按对象位置或身份散列。
  struct laddr_hash_t {
    std::size_t operator()(const laddr_t &laddr) const {
      auto h = laddr.get_high64();
      auto l = laddr.get_low64();
      auto seed = h ^ l;
      boost::hash_combine(seed, h);
      boost::hash_combine(seed, l);
      return static_cast<std::size_t>(seed);
    }
  };
private:
  // 小端字段解码时按低、高顺序传入并拼回完整键。
  constexpr laddr_t(uint64_t low, uint64_t high)
      : value((Unsigned(high) << 64) | Unsigned(low)) {}

  // 序列化和散列共用这两个定宽切片。
  uint64_t get_high64() const { return static_cast<uint64_t>(value >> 64); }
  uint64_t get_low64() const { return static_cast<uint64_t>(value); }

  // Prevent direct construction of laddr_t with an integer,
  // always use laddr_t::from_raw_uint instead.
  // 只在内部直接接收已经排好位的宽整数。
  constexpr explicit laddr_t(Unsigned value) : value(value) {}

  // 用位宽和最低位位置描述字段，统一生成读写掩码。
  template <int LENGTH, int OFFSET>
  struct FieldSpec {
    static constexpr int length = LENGTH;
    static constexpr int offset = OFFSET;
    // 最大字段值尚未移位，掩码则定位到完整地址中的对应位置。
    static constexpr Unsigned MAX = (Unsigned(1) << LENGTH) - 1;
    static constexpr Unsigned MASK = MAX << OFFSET;

    // 按目标类型选择是否需要符号扩展。
    template <typename ReturnType>
    static ReturnType get(const Unsigned &laddr_value) {
      static constexpr uint16_t SHIFT =
        std::numeric_limits<uint64_t>::digits - length;
      // 有符号字段先移到符号位，再算术右移恢复负值。
      if constexpr (std::is_signed_v<ReturnType>) {
        Unsigned v = (laddr_value & MASK) >> OFFSET;
        int64_t signed_v = static_cast<int64_t>(v << SHIFT) >> SHIFT;
        return static_cast<ReturnType>(signed_v);
      } else {
        // 无符号值只需截取并移回低位。
        return static_cast<ReturnType>((laddr_value & MASK) >> OFFSET);
      }
    }
    // 先清空旧字段，再掩掉新值超出字段宽度的部分。
    static void set(Unsigned &laddr_value, Unsigned field_value) {
      laddr_value &= ~MASK;
      laddr_value |= (field_value << OFFSET) & MASK;
    }
  };

  // The upgrade bit position never changes
  // 最高位单独保留给布局升级。
  using UpgradeFlagSpec = FieldSpec<1, 127>;

  // 第一版布局按对象、克隆、内容类别和块号逐层细分地址空间。
  struct layout_v1 {
    // object info:
    // [shard:6][pool:12][reverse_hash:32][local_object_id:26]
    // object content:
    // [local_clone_id:23][is_metadata:1][block_address:27]

    // 对象身份占七十六位，剩余五十一位给对象内容。
    using ObjectInfoSpec    = FieldSpec<76, 51>;
    using ObjectContentSpec = FieldSpec<51, 0>;

    // 分片与池只保留部分位，反转哈希保留三十二位。
    using ShardSpec         = FieldSpec<6,  121>;
    using PoolSpec          = FieldSpec<12, 109>;
    using ReversedHashSpec  = FieldSpec<32, 77>;
    // 同一分布位置下以二十六位局部对象号区分对象。
    using LocalObjectIdSpec = FieldSpec<26, 51>;

    // 克隆编号之后紧跟类别位和二十七位块号。
    using LocalCloneIdSpec  = FieldSpec<23, 28>;
    using MetadataFlagSpec  = FieldSpec<1,  27>;
    using BlockOffsetSpec   = FieldSpec<27, 0>;

    // 三种前缀逐级多保留一个字段，均保留升级位。
    static constexpr Unsigned OBJECT_PREFIX_MASK =
	UpgradeFlagSpec::MASK | ObjectInfoSpec::MASK;
    static constexpr Unsigned CLONE_PREFIX_MASK =
	OBJECT_PREFIX_MASK | LocalCloneIdSpec::MASK;
    static constexpr Unsigned MD_PREFIX_MASK =
	CLONE_PREFIX_MASK | MetadataFlagSpec::MASK;
  };

  // Always alias to the latest layout implementation.
  // All accesses, except for fsck, to the laddr fields should use this alias.
  // 所有字段访问统一使用当前布局定义。
  using layout = layout_v1;

  // 整个逻辑键只存一份宽整数，各字段按需提取。
  Unsigned value;
};
// 对外提供带单元内字节偏移的地址类型。
using laddr_offset_t = laddr_t::laddr_offset_t;

// 全零和全一界定逻辑键空间，全一兼作空地址。
constexpr laddr_t L_ADDR_MAX = laddr_t::from_raw_uint(laddr_t::RAW_VALUE_MAX);
constexpr laddr_t L_ADDR_MIN = laddr_t::from_raw_uint(0);
constexpr laddr_t L_ADDR_NULL = L_ADDR_MAX;

// This enum specifies the conflict condition for laddr allocation.
// 冲突条件决定是否要求整个对象或克隆前缀独占。
enum class laddr_conflict_condition_t {
  // Fixed shard, pool, and reversed_hash, allocate a unique local object id.
  object_prefix_at_object_id,
  // Fixed object prefix, allocate a unique local clone id.
  clone_prefix_at_clone_id,
  // Fixed object prefix, allocate a unique object content value.
  all_at_object_content,
  // Fixed clone prefix, allocate a unique block offset.
  all_at_block_offset,
  // Fixed laddr, conflicts never occur
  all_at_never,
};

// The behavior of handling laddr allocation conflict
// see BtreeLBAManager::search_insert_pos()
// 映射树遇到占用时可顺序寻找空隙，或重新生成候选并查树。
enum class laddr_conflict_policy_t {
  // Find appropriate address by following the lba iterator, only
  // laddr_conflict_policy_t::{all_at_object_content, all_at_block_offset}
  // could use this policy.
  linear_search,
  // Generate a new random hint.
  gen_random,
};

// 地址提示同时约束初始位置、冲突粒度和重试方式。
struct laddr_hint_t {
  // 当前候选会随搜索推进而改变。
  laddr_t addr;
  // 前缀条件补充映射树已有的区间重叠判断。
  laddr_conflict_condition_t condition;
  // 只有允许重选位置时才会使用冲突处理策略。
  laddr_conflict_policy_t policy;
  // 设备块大小按字节给出，用于约束随机候选的对齐。
  extent_len_t block_size;

  // 固定地址要求调用者已排除冲突，映射树发现重叠会触发断言。
  static laddr_hint_t create_as_fixed(
    laddr_t laddr,
    extent_len_t block_size = laddr_t::UNIT_SIZE)
  {
    return {
      laddr,
      laddr_conflict_condition_t::all_at_never,
      laddr_conflict_policy_t::linear_search,
      block_size
    };
  }
  // 全局元数据在零对象前缀内选择对齐起点。
  static laddr_hint_t create_global_md_hint(
    extent_len_t block_size = laddr_t::UNIT_SIZE);
  // 对象节点使用局部对象号零并保留分布信息。
  static laddr_hint_t create_onode_hint(
    laddr_shard_t shard,
    laddr_pool_t pool,
    laddr_crush_hash_t crush,
    extent_len_t block_size);

  // According to the state of Onode, there are 6 valid cases when constructing
  // laddr hint:
  // |No.|object id|clone id|is metadata|description|
  // | 1 | N | N | N | write data to a fresh object                       |
  // | 2 | N | N | Y | write omap/xattr to a fresh object                 |
  // | 3 | N | Y | N | invalid case                                       |
  // | 4 | N | Y | Y | invalid case                                       |
  // | 5 | Y | N | N | clone existing onode                               |
  // | 6 | Y | N | Y | clone existing onode that might only contains omap |
  // | 7 | Y | Y | N | it might occur if first write omap then write data |
  // | 8 | Y | Y | Y | allocate omap extents in existing onode            |

  // 1
  // 首次写数据时为整个对象申请独立前缀。
  static laddr_hint_t create_fresh_object_data_hint(
    laddr_shard_t shard,
    laddr_pool_t pool,
    laddr_crush_hash_t crush,
    extent_len_t block_size);
  // 2
  // 首次写元数据也需确定对象号，同时置元数据位。
  static laddr_hint_t create_fresh_object_md_hint(
    laddr_shard_t shard,
    laddr_pool_t pool,
    laddr_crush_hash_t crush,
    extent_len_t block_size);
  // 5
  // 已有对象号时只为新克隆选择编号。
  static laddr_hint_t create_clone_object_data_hint(
    laddr_shard_t shard,
    laddr_pool_t pool,
    laddr_crush_hash_t crush,
    local_object_id_t object_id,
    extent_len_t block_size);
  // 6
  // 元数据克隆保留原对象身份并切换到元数据区。
  static laddr_hint_t create_clone_object_md_hint(
    laddr_shard_t shard,
    laddr_pool_t pool,
    laddr_crush_hash_t crush,
    local_object_id_t object_id,
    extent_len_t block_size);
  // 7
  // 已有克隆的数据起点由前缀唯一确定。
  static laddr_hint_t create_object_data_hint(
    laddr_t clone_prefix,
    extent_len_t block_size);
  // 8
  // 同一克隆的多个元数据块通过不同块偏移区分。
  static laddr_hint_t create_object_md_hint(
    laddr_t clone_prefix,
    extent_len_t block_size);

  // 临时对象先尝试克隆号零，冲突后才重选。
  static laddr_hint_t create_temp_object_data_hint(
    laddr_shard_t shard,
    laddr_pool_t pool,
    laddr_crush_hash_t crush,
    local_object_id_t object_id,
    extent_len_t block_size);
  // 临时元数据沿用临时对象的初始克隆前缀。
  static laddr_hint_t create_temp_object_md_hint(
    laddr_shard_t shard,
    laddr_pool_t pool,
    laddr_crush_hash_t crush,
    local_object_id_t id,
    extent_len_t block_size);

  // 只生成与上次不同的候选，空闲性由调用者重新检查。
  void find_next_random();

  // 检查除字节区间重叠之外的键或前缀冲突。
  bool conflict_with(laddr_t other) const {
    switch (condition) {
    // 新对象不可与任何已有克隆共享对象前缀。
    case laddr_conflict_condition_t::object_prefix_at_object_id:
      assert(addr.is_object_address());
      return addr.get_object_prefix() == other.get_object_prefix();
    // 新克隆只需避开同一对象内已经使用的克隆前缀。
    case laddr_conflict_condition_t::clone_prefix_at_clone_id:
      assert(addr.is_object_address());
      return addr.get_clone_prefix() == other.get_clone_prefix();
    // 其余条件比较完整键，固定地址也不会跳过相等检查。
    case laddr_conflict_condition_t::all_at_object_content:
    case laddr_conflict_condition_t::all_at_block_offset:
    case laddr_conflict_condition_t::all_at_never:
      return addr == other;
    default:
      __builtin_unreachable();
    }
  }

  // 给映射树提供查找下界，确保同前缀内位于候选之前的键也被检查。
  laddr_t lower_boundary() const {
    switch (condition) {
    // 对象级独占从该对象的首个克隆和首块查起。
    case laddr_conflict_condition_t::object_prefix_at_object_id:
      assert(addr.is_object_address());
      return addr.with_object_content(0);
    // 克隆级独占还需覆盖排在元数据之前的数据区域。
    case laddr_conflict_condition_t::clone_prefix_at_clone_id:
      assert(addr.is_object_address());
      return addr.with_offset_by_blocks(0).without_metadata();
    // 只要求完整地址不冲突时直接从候选位置查询。
    case laddr_conflict_condition_t::all_at_object_content:
    case laddr_conflict_condition_t::all_at_block_offset:
    case laddr_conflict_condition_t::all_at_never:
      return addr;
    default:
      __builtin_unreachable();
    }
  }

  // 提示相等还要求策略、条件和块大小一致。
  bool operator==(const laddr_hint_t&) const = default;
};
std::ostream &operator<<(std::ostream &out, const laddr_hint_t &hint);

// 空提示仅表示尚无候选，不能对其调用随机重选。
constexpr laddr_hint_t LADDR_HINT_NULL = {
  L_ADDR_NULL,
  laddr_conflict_condition_t::all_at_never,
  laddr_conflict_policy_t::gen_random,
  /*block_size=*/ 0
};

// 紧凑磁盘布局按低半字、高半字依次保存逻辑键。
struct __attribute__((packed)) laddr_le_t {
  ceph_le64 low64;
  ceph_le64 high64;

  using orig_type = laddr_t;

  // 缺省值对应逻辑空地址。
  laddr_le_t() : laddr_le_t(L_ADDR_NULL) {}
  laddr_le_t(const laddr_le_t &) = default;
  // 从内存键提取两半并分别转换为小端。
  explicit laddr_le_t(const laddr_t &addr)
    : low64(addr.get_low64()), high64(addr.get_high64()) {}

  // 读回时按同一顺序重组逻辑键。
  operator laddr_t() const {
    return laddr_t(low64, high64);
  }
  // 覆盖已存在的磁盘字段时必须同步更新两半。
  laddr_le_t& operator=(laddr_t addr) {
    low64 = addr.get_low64();
    high64 = addr.get_high64();
    return *this;
  }

  bool operator==(const laddr_le_t&) const = default;
};

/**
 * pladdr_t
 *
 * The value of LBA tree leaf node entries, stores either the physical address
 * of the logical extent, or the value of local_clone_id field of the intermediate
 * key which points to the physical lba mapping.
 */
// 映射值可直接给出物理位置，也可通过另一克隆号间接寻址。
struct pladdr_t {
  // 逻辑分支只存局部克隆号，其他字段由映射键提供。
  std::variant<local_clone_id_t, paddr_t> pladdr;

  pladdr_t() = default;
  pladdr_t(const pladdr_t &) = default;
  // 已知目标克隆编号时构造间接引用。
  explicit pladdr_t(local_clone_id_t id)
    : pladdr(id) {}
  // 直接映射保留完整物理地址及其标签。
  constexpr explicit pladdr_t(paddr_t paddr)
    : pladdr(paddr) {}

  // 第一个分支表示需要结合原键重建逻辑位置。
  bool is_laddr() const {
    return pladdr.index() == 0;
  }

  // 第二个分支可直接提取物理地址。
  bool is_paddr() const {
    return pladdr.index() == 1;
  }

  // 更新为直接映射时替换原有分支。
  pladdr_t& operator=(paddr_t paddr) {
    pladdr = paddr;
    return *this;
  }

  // 改成间接映射时只保留目标克隆号。
  pladdr_t& operator=(local_clone_id_t id) {
    pladdr = id;
    return *this;
  }

  // 分支和载荷都相同才是相同映射值。
  bool operator==(const pladdr_t &) const = default;

  // 物理读取前须确认当前值为直接映射。
  paddr_t get_paddr() const {
    assert(pladdr.index() == 1);
    return paddr_t(std::get<1>(pladdr));
  }

  // 间接引用只允许从克隆号分支读取。
  local_clone_id_t get_local_clone_id() const {
    assert(pladdr.index() == 0);
    return std::get<0>(pladdr);
  }

  // The corresponding lba key with stored local clone id is the real
  // intermediate key.
  // 用目标克隆号替换原键对应字段，保留对象和块偏移。
  laddr_t build_laddr(laddr_t key) const {
    return key.with_local_clone_id(get_local_clone_id());
  }
};

// 空映射显式使用物理空地址，默认构造的首分支是克隆号。
constexpr pladdr_t PL_ADDR_NULL = pladdr_t(P_ADDR_NULL);
std::ostream &operator<<(std::ostream &out, const pladdr_t &pladdr);

// 磁盘标签与内存变体下标顺序相反，转换时须显式映射。
enum class addr_type_t : uint8_t {
  PADDR=0,
  LADDR=1,
  MAX=2	// or NONE
};

// 用八字节载荷和一个类别字段保存两种映射。
struct __attribute__((packed)) pladdr_le_t {
  // 逻辑分支只使用载荷中的局部克隆号。
  ceph_le64 addr;
  // 读取时依赖标签区分克隆编号和物理地址。
  addr_type_t addr_type;

  // 默认磁盘值显式编码为空物理地址。
  pladdr_le_t() : pladdr_le_t(PL_ADDR_NULL) {}
  pladdr_le_t(const pladdr_le_t &) = default;
  // 按内存分支同时选择载荷内容和对应磁盘标签。
  explicit pladdr_le_t(const pladdr_t &addr)
    : addr(ceph_le64(addr.is_laddr()
		     ? addr.get_local_clone_id()
		     : addr.get_paddr().internal_paddr)),
      addr_type(addr.is_laddr()
		? addr_type_t::LADDR
		: addr_type_t::PADDR)
  {}

  // 解码逻辑引用时缩窄到克隆号，物理引用则保留全部位。
  operator pladdr_t() const {
    if (addr_type == addr_type_t::LADDR) {
      return pladdr_t(static_cast<local_clone_id_t>(addr));
    } else {
      // 除逻辑标签外只接受明确的物理标签。
      assert(addr_type == addr_type_t::PADDR);
      return pladdr_t(paddr_t(addr));
    }
  }
};

// 为通用树代码按键类型提供上下界和空键。
template <typename T>
struct min_max_t {};

// 逻辑树按完整逻辑地址空间取界。
template <>
struct min_max_t<laddr_t> {
  static constexpr laddr_t max = L_ADDR_MAX;
  static constexpr laddr_t min = L_ADDR_MIN;
  static constexpr laddr_t null = L_ADDR_NULL;
};

// 物理树按带设备号的物理地址空间取界。
template <>
struct min_max_t<paddr_t> {
  static constexpr paddr_t max = P_ADDR_MAX;
  static constexpr paddr_t min = P_ADDR_MIN;
  static constexpr paddr_t null = P_ADDR_NULL;
};

// 区间引用计数初值为一，持久化时转换为小端。
using extent_ref_count_t = uint32_t;
constexpr extent_ref_count_t EXTENT_DEFAULT_REF_COUNT = 1;

using extent_ref_count_le_t = ceph_le32;

// 逻辑范围用起始键和字节长度成对传递。
struct laddr_list_t : std::list<std::pair<laddr_t, extent_len_t>> {
  template <typename... T>
  laddr_list_t(T&&... args)
    : std::list<std::pair<laddr_t, extent_len_t>>(std::forward<T>(args)...) {}
};
// 物理范围保留设备位置和对应的字节长度。
struct paddr_list_t : std::list<std::pair<paddr_t, extent_len_t>> {
  template <typename... T>
  paddr_list_t(T&&... args)
    : std::list<std::pair<paddr_t, extent_len_t>>(std::forward<T>(args)...) {}
};

std::ostream &operator<<(std::ostream &out, const laddr_list_t &rhs);
std::ostream &operator<<(std::ostream &out, const paddr_list_t &rhs);

/* identifies type of extent, used for interpretting deltas, managing
 * writeback.
 *
 * Note that any new extent type needs to be added to
 * Cache::get_extent_by_type in cache.cc
 */
// 区间类型随日志持久化，重放据此区分实际区间与控制增量。
enum class extent_types_t : uint8_t {
  // 根块与逻辑地址映射树节点通过物理位置定位。
  ROOT = 0,
  LADDR_INTERNAL = 1,
  LADDR_LEAF = 2,
  DINK_LADDR_LEAF = 3, // should only be used for unitttests
  // 从根元数据到对象数据块均通过逻辑地址映射。
  ROOT_META = 4,
  OMAP_INNER = 5,
  OMAP_LEAF = 6,
  ONODE_BLOCK_STAGED = 7,
  COLL_BLOCK = 8,
  OBJECT_DATA_BLOCK = 9,
  // the following two types are not extent types,
  // they are just used to indicates paddr allocation deltas
  // 分配变化和日志尾推进只作为增量记录，不代表独立区间。
  ALLOC_INFO = 10,
  JOURNAL_TAIL = 11,
  // Test Block Types
  TEST_BLOCK = 12,
  TEST_BLOCK_PHYSICAL = 13,
  // 反向映射树按物理地址组织，节点自身也由物理地址定位。
  BACKREF_INTERNAL = 14,
  BACKREF_LEAF = 15,
  // 日志节点单独编号，分类时仍属于逻辑元数据。
  LOG_NODE = 16,
  // None and the number of valid extent_types_t
  NONE = 17,
};
// 磁盘类型占一字节，空类型同时界定有效编号上界。
using extent_types_le_t = uint8_t;
constexpr auto EXTENT_TYPES_MAX = static_cast<uint8_t>(extent_types_t::NONE);

// 反向映射树节点大小以字节计。
constexpr size_t BACKREF_NODE_SIZE = 4096;

std::ostream &operator<<(std::ostream &out, extent_types_t t);

// 生产区间中只有对象数据块归入数据类别。
constexpr bool is_data_type(extent_types_t type) {
  return type == extent_types_t::OBJECT_DATA_BLOCK ||
         type == extent_types_t::TEST_BLOCK;
}

// 逻辑元数据除连续编号区间外还包括单独编号的日志节点。
constexpr bool is_logical_metadata_type(extent_types_t type) {
  return (type >= extent_types_t::ROOT_META &&
         type <= extent_types_t::COLL_BLOCK) ||
	 type == extent_types_t::LOG_NODE;
}

// 逻辑区间由映射树定位，须属于逻辑元数据或数据之一。
constexpr bool is_logical_type(extent_types_t type) {
  if ((type >= extent_types_t::ROOT_META &&
       type <= extent_types_t::OBJECT_DATA_BLOCK) ||
      type == extent_types_t::TEST_BLOCK ||
      type == extent_types_t::LOG_NODE) {
    // 用独立分类核对枚举范围，防止新增类型时两处判断失配。
    assert(is_logical_metadata_type(type) ||
           is_data_type(type));
    return true;
  } else {
    // 未命中范围的类型不能被其他判断归入逻辑区间。
    assert(!is_logical_metadata_type(type) &&
           !is_data_type(type));
    return false;
  }
}

// 根块与通过逻辑地址访问的根元数据块分属不同类别。
constexpr bool is_root_type(extent_types_t type) {
  return type == extent_types_t::ROOT;
}

// 识别维护逻辑到物理地址映射的树节点。
constexpr bool is_lba_node(extent_types_t type) {
  return type == extent_types_t::LADDR_INTERNAL ||
         type == extent_types_t::LADDR_LEAF ||
         type == extent_types_t::DINK_LADDR_LEAF;
}

// 反向映射内部节点和叶节点都走专用管理路径。
constexpr bool is_backref_node(extent_types_t type) {
  return type == extent_types_t::BACKREF_INTERNAL ||
         type == extent_types_t::BACKREF_LEAF;
}

// 两棵映射树的节点都需要按物理位置处理。
constexpr bool is_lba_backref_node(extent_types_t type) {
  return is_lba_node(type) || is_backref_node(type);
}

// 根块和两棵映射树的节点可直接按物理地址定位。
constexpr bool is_physical_type(extent_types_t type) {
  if (type <= extent_types_t::DINK_LADDR_LEAF ||
      (type >= extent_types_t::TEST_BLOCK_PHYSICAL &&
       type <= extent_types_t::BACKREF_LEAF)) {
    // 以具体类别复核依赖枚举顺序的范围判断。
    assert(is_root_type(type) ||
           is_lba_backref_node(type) ||
           type == extent_types_t::TEST_BLOCK_PHYSICAL);
    return true;
  } else {
    // 控制增量和逻辑区间都不能被当成物理节点。
    assert(!is_root_type(type) &&
           !is_lba_backref_node(type) &&
           type != extent_types_t::TEST_BLOCK_PHYSICAL);
    return false;
  }
}

// 回收时可通过反向映射查找逻辑区间和逻辑地址树节点。
constexpr bool is_backref_mapped_type(extent_types_t type) {
  if ((type >= extent_types_t::LADDR_INTERNAL &&
       type <= extent_types_t::OBJECT_DATA_BLOCK) ||
      type == extent_types_t::TEST_BLOCK ||
      type == extent_types_t::TEST_BLOCK_PHYSICAL ||
      type == extent_types_t::LOG_NODE) {
    // 核对被跟踪的类别，反向映射树节点自身不在其中。
    assert(is_logical_type(type) ||
	   is_lba_node(type) ||
	   type == extent_types_t::TEST_BLOCK_PHYSICAL);
    return true;
  } else {
    // 未命中的类型不应进入普通反向映射登记路径。
    assert(!is_logical_type(type) &&
	   !is_lba_node(type) &&
	   type != extent_types_t::TEST_BLOCK_PHYSICAL);
    return false;
  }
}

// 实际区间只包含逻辑或物理两类，排除分配与日志尾控制记录。
constexpr bool is_real_type(extent_types_t type) {
  if (type <= extent_types_t::OBJECT_DATA_BLOCK ||
      (type >= extent_types_t::TEST_BLOCK &&
       type <= extent_types_t::LOG_NODE)) {
    // 分类成功时校验该区间确有一种寻址方式。
    assert(is_logical_type(type) ||
           is_physical_type(type));
    return true;
  } else {
    // 排除项也须同时不属于两种实际区间。
    assert(!is_logical_type(type) &&
           !is_physical_type(type));
    return false;
  }
}

std::ostream &operator<<(std::ostream &out, extent_types_t t);

// 区分缓存写回和直写策略。
enum class write_policy_t {
  WRITE_BACK,
  WRITE_THROUGH
};

std::ostream& operator<<(std::ostream& out, write_policy_t w);

/**
 * rewrite_gen_t
 *
 * The goal is to group the similar aged extents in the same segment for better
 * bimodel utilization distribution, and also to the same device tier. For EPM,
 * it has the flexibility to make placement decisions by re-assigning the
 * generation. And each non-inline generation will be statically mapped to a
 * writer in EPM.
 *
 * All the fresh and dirty extents start with INIT_GENERATION upon allocation,
 * and they will be assigned to INLINE/OOL generation by EPM before the initial
 * writes. After that, the generation can only be increased upon rewrite.
 *
 * Note, although EPM can re-assign the generations according to the tiering
 * status, it cannot decrease the generation for the correctness of space
 * reservation. It may choose to assign a larger generation if the extent is
 * hinted cold, or if want to evict extents to the cold tier. And it may choose
 * to not increase the generation if want to keep the hot tier as filled as
 * possible.
 */
// 放置管理器用代次选择写入位置，重写时不能降低代次以免破坏空间预留。
using rewrite_gen_t = uint8_t;

// INIT_GENERATION requires EPM decision to INLINE/OOL_GENERATION
// 零表示等待放置决策，一表示随日志写入，二是首个带外写入代次。
constexpr rewrite_gen_t INIT_GENERATION = 0;
constexpr rewrite_gen_t INLINE_GENERATION = 1; // to the journal
constexpr rewrite_gen_t OOL_GENERATION = 2;

// All the rewritten extents start with MIN_REWRITE_GENERATION
// 已写区间重写时从第三代开始，最大值保留为空代次。
constexpr rewrite_gen_t MIN_REWRITE_GENERATION = 3;
constexpr rewrite_gen_t NULL_GENERATION =
  std::numeric_limits<rewrite_gen_t>::max();

struct rewrite_gen_printer_t {
  rewrite_gen_t gen;
};

std::ostream &operator<<(std::ostream &out, rewrite_gen_printer_t gen);

// 带外写入器从零编号，调用者须先排除初始代和日志内联代。
constexpr std::size_t generation_to_writer(rewrite_gen_t gen) {
  // caller to assert the gen is in the reasonable range
  return gen - OOL_GENERATION;
}

// before EPM decision
// 放置前允许尚未决策的初始值，重写目标还可比当前上限多一代。
constexpr bool is_target_rewrite_generation(
  rewrite_gen_t gen,
  rewrite_gen_t max_gen) {
  return gen == INIT_GENERATION ||
         (gen >= MIN_REWRITE_GENERATION &&
	  gen <= max_gen + 1);
}

// after EPM decision
// 放置完成后只接受从内联代到配置上限之间的实际代次。
constexpr bool is_rewrite_generation(
  rewrite_gen_t gen,
  rewrite_gen_t max_gen) {
  return gen >= INLINE_GENERATION &&
	 gen <= max_gen;
}

// 数据与元数据可按类别分开选择写入位置。
enum class data_category_t : uint8_t {
  METADATA = 0,
  DATA,
  NUM
};

std::ostream &operator<<(std::ostream &out, data_category_t c);

// 数据块进入数据类别，其他类型统一归到元数据类别。
constexpr data_category_t get_extent_category(extent_types_t type) {
  if (is_data_type(type)) {
    return data_category_t::DATA;
  } else {
    return data_category_t::METADATA;
  }
}

// 判断区间类别是否具备原地重写资格。
bool can_inplace_rewrite(extent_types_t type);

// type for extent modification time, milliseconds since the epoch
// 内存使用低分辨率系统时钟，日志使用有符号毫秒数。
using sea_time_point = seastar::lowres_system_clock::time_point;
using sea_duration = seastar::lowres_system_clock::duration;
using mod_time_point_t = int64_t;

// 写入记录头前转换为从时钟纪元起算的毫秒数。
constexpr mod_time_point_t
timepoint_to_mod(const sea_time_point &t) {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
      t.time_since_epoch()).count();
}

// 重放时按毫秒解释磁盘值并恢复本地时钟精度。
constexpr sea_time_point
mod_to_timepoint(mod_time_point_t t) {
  return sea_time_point(std::chrono::duration_cast<sea_duration>(
      std::chrono::milliseconds(t)));
}

// 默认时间点及其毫秒表示共同标记尚无修改时间。
constexpr auto NULL_TIME = sea_time_point();
constexpr auto NULL_MOD_TIME = timepoint_to_mod(NULL_TIME);

struct sea_time_point_printer_t {
  sea_time_point tp;
};
std::ostream &operator<<(std::ostream &out, sea_time_point_printer_t tp);

struct mod_time_point_printer_t {
  mod_time_point_t tp;
};
std::ostream &operator<<(std::ostream &out, mod_time_point_printer_t tp);

// 合并两组区间的修改时间，权重按区间个数计算。
constexpr sea_time_point
get_average_time(const sea_time_point& t1, std::size_t n1,
                 const sea_time_point& t2, std::size_t n2) {
  // 两个时间点都须有效，且总权重不能为零。
  assert(t1 != NULL_TIME);
  assert(t2 != NULL_TIME);
  auto new_size = n1 + n2;
  assert(new_size > 0);
  auto c1 = t1.time_since_epoch().count();
  auto c2 = t2.time_since_epoch().count();
  // 先做整数除法再乘权重，结果会丢失除法余数。
  auto c_ret = c1 / new_size * n1 + c2 / new_size * n2;
  return sea_time_point(sea_duration(c_ret));
}

/* description of a new physical extent */
// 完整写入的区间把类型、逻辑位置和数据载荷放在一起。
struct extent_t {
  // 区间类型会复制到日志描述符中。
  extent_types_t type;  ///< type of extent
  // 非逻辑区间没有对应逻辑键，使用空地址。
  laddr_t addr;         ///< laddr of extent (L_ADDR_NULL for non-logical)
  // 缓冲区长度就是数据区占用字节数，提交前须满足块对齐。
  ceph::bufferlist bl;  ///< payload, bl.length() == length, aligned
};

// 版本号用于判断增量应接在哪个区间版本之后。
using extent_version_t = uint32_t;

/* description of a mutation to a physical extent */
// 日志增量携带重放所需的目标身份、前置状态和变更内容。
struct delta_info_t {
  // 按类型分派普通修改、分配变化或日志尾推进。
  extent_types_t type = extent_types_t::NONE;  ///< delta type
  // 记录目标物理位置，分段地址还要核对所属段是否已复用。
  paddr_t paddr;                               ///< physical address
  // 逻辑目标可同时携带映射键，缺省为空。
  laddr_t laddr = L_ADDR_NULL;                 ///< logical address
  // 逐条核对版本时，旧校验值为 CRC_NULL 就跳过对旧内容的校验。
  checksum_t prev_crc = 0;
  // 环形日志对可原地重写的数据按物理地址保留最后一次应用的校验值，重放结束后再核对。
  checksum_t final_crc = 0;
  // 此长度描述目标区间的字节数，增量载荷长度另取缓冲区大小。
  extent_len_t length = 0;                     ///< extent length
  // 分段地址或不可原地重写的区间逐条核对前置版本，原地写回可能已改变盘上版本。
  extent_version_t pversion;                   ///< prior version
  // 保存目标区间所在段的序号，可能不同于承载增量的日志段。
  segment_seq_t ext_seq;		       ///< seq of the extent's segment
  // 分段地址能查到当前段信息时，类型或序号不符就跳过这条过期增量。
  segment_type_t seg_type;
  // 变长增量载荷随元数据编码，不占完整区间的数据区。
  ceph::bufferlist bl;                         ///< payload

  // 固定字段先行，最后编码带长度的变更内容。
  DENC(delta_info_t, v, p) {
    DENC_START(1, 1, p);
    denc(v.type, p);
    denc(v.paddr, p);
    denc(v.laddr, p);
    denc(v.prev_crc, p);
    denc(v.final_crc, p);
    denc(v.length, p);
    denc(v.pversion, p);
    denc(v.ext_seq, p);
    denc(v.seg_type, p);
    denc(v.bl, p);
    DENC_FINISH(p);
  }

  // 此相等判断未比较段类型，不能代替重放时对段身份的核验。
  bool operator==(const delta_info_t &rhs) const {
    return (
      type == rhs.type &&
      paddr == rhs.paddr &&
      laddr == rhs.laddr &&
      prev_crc == rhs.prev_crc &&
      final_crc == rhs.final_crc &&
      length == rhs.length &&
      pversion == rhs.pversion &&
      ext_seq == rhs.ext_seq &&
      bl == rhs.bl
    );
  }
};

std::ostream &operator<<(std::ostream &out, const delta_info_t &delta);

/* contains the latest journal tail information */
// 后台事务把两类重放起点写入同一条增量，任一位置都可能沿用旧值。
struct journal_tail_delta_t {
  // 需要恢复反向映射时跳过此位置之前的分配增量。
  journal_seq_t alloc_tail;
  // 纯随机块后端的裁剪器只用脏区间起点，其他组合取两个起点中较早者。
  journal_seq_t dirty_tail;

  // 编码先写分配尾再写脏尾，顺序与段头中的两个字段不同。
  DENC(journal_tail_delta_t, v, p) {
    DENC_START(1, 1, p);
    denc(v.alloc_tail, p);
    denc(v.dirty_tail, p);
    DENC_FINISH(p);
  }
};

std::ostream &operator<<(std::ostream &out, const journal_tail_delta_t &delta);

// 对象数据描述符跟踪逻辑预留范围及本次是否需要回写。
class object_data_t {
  // 空基址表示对象尚未预留数据区域。
  laddr_t reserved_data_base = L_ADDR_NULL;
  // 预留长度以字节计，不能据此推断实际物理占用。
  extent_len_t reserved_data_len = 0;

  // 修改标记只存在于内存，初次从磁盘恢复时为假。
  bool dirty = false;
public:
  // 装入原有范围时不触发回写。
  object_data_t(
    laddr_t reserved_data_base,
    extent_len_t reserved_data_len)
    : reserved_data_base(reserved_data_base),
      reserved_data_len(reserved_data_len) {}

  // 访问对象数据时以预留起点换算逻辑位置。
  laddr_t get_reserved_data_base() const {
    return reserved_data_base;
  }

  // 读取当前预留范围的字节长度。
  extent_len_t get_reserved_data_len() const {
    return reserved_data_len;
  }

  // 是否存在预留由基址判断，不能仅看长度。
  bool is_null() const {
    return reserved_data_base == L_ADDR_NULL;
  }

  // 调用方据此决定是否更新对象节点中的描述符。
  bool must_update() const {
    return dirty;
  }

  // 替换整个范围时同时更新起点和长度，并标记待回写。
  void update_reserved(
    laddr_t base,
    extent_len_t len) {
    dirty = true;
    reserved_data_base = base;
    reserved_data_len = len;
  }

  // 只改变预留长度时原有逻辑基址保持不动。
  void update_len(
    extent_len_t len) {
    dirty = true;
    reserved_data_len = len;
  }

  // 清空也要回写，避免下次读取沿用旧预留范围。
  void clear() {
    dirty = true;
    reserved_data_base = L_ADDR_NULL;
    reserved_data_len = 0;
  }
};
// 构造未预留且无需更新的初始状态。
constexpr object_data_t get_null_object_data() {
  return object_data_t{L_ADDR_NULL, 0};
}

// 对象节点只持久化小端基址和长度，省略内存修改标记。
struct __attribute__((packed)) object_data_le_t {
  laddr_le_t reserved_data_base = laddr_le_t(L_ADDR_NULL);
  extent_len_le_t reserved_data_len = init_extent_len_le(0);

  // 把当前预留范围同步到紧凑字段。
  void update(const object_data_t &nroot) {
    reserved_data_base = nroot.get_reserved_data_base();
    reserved_data_len = init_extent_len_le(nroot.get_reserved_data_len());
  }

  // 读取后重新构造未修改的内存描述符。
  object_data_t get() const {
    return object_data_t(
      reserved_data_base,
      reserved_data_len);
  }
};

// 以树用途区分扩展属性、对象映射和日志。
enum class omap_type_t : uint8_t {
  XATTR = 0,
  OMAP,
  LOG,
  NONE
};
std::ostream &operator<<(std::ostream &out, const omap_type_t &type);

// 内存树根把持久化位置与本次分配提示放在一起。
struct omap_root_t {
  // 逻辑地址为空表示尚无根节点。
  laddr_t addr = L_ADDR_NULL;
  // 树深度随根分裂或收缩而变化。
  depth_t depth = 0;
  // 新节点选址继承调用者提供的对象上下文。
  laddr_hint_t hint = LADDR_HINT_NULL;
  // 只在根描述发生更新后要求持有者回写。
  bool mutated = false;
  // 类别决定该根服务哪种键值数据。
  omap_type_t type = omap_type_t::NONE;

  omap_root_t() = default;
  // 用已有根和当前提示构造时保持未修改状态。
  omap_root_t(laddr_t addr, depth_t depth, laddr_hint_t hint, omap_type_t type)
    : addr(addr),
      depth(depth),
      hint(hint),
      type(type) {}

  omap_root_t(const omap_root_t &o) = default;
  omap_root_t(omap_root_t &&o) = default;
  omap_root_t &operator=(const omap_root_t &o) = default;
  omap_root_t &operator=(omap_root_t &&o) = default;

  // 是否有树由根地址决定，与提示是否存在无关。
  bool is_null() const {
    return addr == L_ADDR_NULL;
  }

  // 节点内容变动未必改变根描述，此处只报告后者。
  bool must_update() const {
    return mutated;
  }
  
  // 根变化时同步替换位置、深度、提示和用途，并通知持有者回写。
  void update(laddr_t _addr, depth_t _depth, laddr_hint_t _hint, omap_type_t _type) {
    mutated = true;
    addr = _addr;
    depth = _depth;
    hint = _hint;
    type = _type;
  }
  
  // 树遍历从此逻辑位置开始。
  laddr_t get_location() const {
    return addr;
  }

  // 读取根对应的树深度。
  depth_t get_depth() const {
    return depth;
  }

  // 后续分配从当前根取得选址约束。
  laddr_hint_t get_hint() const {
    return hint;
  }

  // 回写时还需保留树用途。
  omap_type_t get_type() const {
    return type;
  }
};
std::ostream &operator<<(std::ostream &out, const omap_root_t &root);

// 磁盘根省略分配提示和修改标记，只保存定位及解释树所需的字段。
class __attribute__((packed)) omap_root_le_t {
  // 空逻辑地址与零深度表示尚未建立根。
  laddr_le_t addr = laddr_le_t(L_ADDR_NULL);
  depth_le_t depth = init_depth_le(0);
  // 即使树为空也可预先指定用途。
  omap_type_t type = omap_type_t::NONE;

public: 
  omap_root_le_t() = default;
  
  // 将已有根的深度转换为小端字段。
  omap_root_le_t(laddr_t addr, depth_t depth, omap_type_t type)
    : addr(addr), depth(init_depth_le(depth)), type(type) {}

  // 只指定用途时沿用空位置和零深度。
  omap_root_le_t(omap_type_t type) : type(type) {}

  omap_root_le_t(const omap_root_le_t &o) = default;
  omap_root_le_t(omap_root_le_t &&o) = default;
  omap_root_le_t &operator=(const omap_root_le_t &o) = default;
  omap_root_le_t &operator=(omap_root_le_t &&o) = default;
  
  // 把内存根的三个持久化字段同步写入。
  void update(const omap_root_t &nroot) {
    addr = nroot.get_location();
    depth = init_depth_le(nroot.get_depth());
    type = nroot.get_type();
  }
  
  // 读回时由调用者补充本次分配提示。
  omap_root_t get(laddr_hint_t hint) const {
    return omap_root_t(addr, depth, hint, type);
  }
  
  // 可在构造内存根前单独读取用途。
  omap_type_t get_type() const {
    return type;
  }
};

/**
 * phy_tree_root_t
 */
// 逻辑地址树和反向映射树共用物理根描述。
class __attribute__((packed)) phy_tree_root_t {
  // 根位置直接使用物理地址，写入前可能仍相对记录定位。
  paddr_le_t root_addr;
  // 树深度独立于根的物理位置。
  depth_le_t depth = init_extent_len_le(0);
  
public:
  phy_tree_root_t() = default;
  
  // 用给定物理位置和树深度初始化紧凑根字段。
  phy_tree_root_t(paddr_t addr, depth_t depth)
    : root_addr(addr), depth(init_depth_le(depth)) {}

  phy_tree_root_t(const phy_tree_root_t &o) = default;
  phy_tree_root_t(phy_tree_root_t &&o) = default;
  phy_tree_root_t &operator=(const phy_tree_root_t &o) = default;
  phy_tree_root_t &operator=(phy_tree_root_t &&o) = default;
  
  // 读取当前根地址，调用者仍需识别相对标记。
  paddr_t get_location() const {
    return root_addr;
  }

  // 根搬迁时可单独替换位置。
  void set_location(paddr_t location) {
    root_addr = location;
  }

  // 将磁盘深度还原为内存值。
  depth_t get_depth() const {
    return depth;
  }

  // 树高度变化时更新小端字段。
  void set_depth(depth_t ndepth) {
    depth = ndepth;
  }

  // 记录落点确定后，将根的记录相对引用转换为实际位置。
  void adjust_addrs_from_base(paddr_t base) {
    paddr_t _root_addr = root_addr;
    // 绝对位置无需调整，相对位置必须满足记录相对地址约定。
    if (_root_addr.is_relative()) {
      root_addr = base.add_record_relative(_root_addr);
    }
  }
};

// 集合映射的根描述记录一个逻辑区间及其更新状态。
class coll_root_t {
  // 集合映射区间的逻辑起点。
  laddr_t addr = L_ADDR_NULL;
  // 区间大小按字节计。
  extent_len_t size = 0;

  // 标记持有者是否需要同步新的位置和大小。
  bool mutated = false;

public:
  coll_root_t() = default;
  // 从已有范围恢复时保持未修改状态。
  coll_root_t(laddr_t addr, extent_len_t size) : addr(addr), size(size) {}

  coll_root_t(const coll_root_t &o) = default;
  coll_root_t(coll_root_t &&o) = default;
  coll_root_t &operator=(const coll_root_t &o) = default;
  coll_root_t &operator=(coll_root_t &&o) = default;
  
  // 返回本次是否替换过集合根。
  bool must_update() const {
    return mutated;
  }
  
  // 搬迁或调整大小时成对更新范围并标记回写。
  void update(laddr_t _addr, extent_len_t _s) {
    mutated = true;
    addr = _addr;
    size = _s;
  }
  
  // 读取集合映射时使用当前逻辑位置。
  laddr_t get_location() const {
    return addr;
  }

  // 按记录的字节数确定读取范围。
  extent_len_t get_size() const {
    return size;
  }
};

/**
 * coll_root_le_t
 *
 * Information for locating CollectionManager information, to be embedded
 * in root block.
 */
// 集合根的紧凑表示只保存逻辑地址和小端字节长度。
class __attribute__((packed)) coll_root_le_t {
  laddr_le_t addr;
  extent_len_le_t size = init_extent_len_le(0);
  
public:
  coll_root_le_t() = default;
  
  // 新建磁盘描述符时先转换长度字节序。
  coll_root_le_t(laddr_t laddr, extent_len_t size)
    : addr(laddr), size(init_extent_len_le(size)) {}


  coll_root_le_t(const coll_root_le_t &o) = default;
  coll_root_le_t(coll_root_le_t &&o) = default;
  coll_root_le_t &operator=(const coll_root_le_t &o) = default;
  coll_root_le_t &operator=(coll_root_le_t &&o) = default;
  
  // 回写时同步更新集合映射的位置和大小。
  void update(const coll_root_t &nroot) {
    addr = nroot.get_location();
    size = init_extent_len_le(nroot.get_size());
  }
  
  // 重建内存描述符时不继承旧的修改标记。
  coll_root_t get() const {
    return coll_root_t(addr, size);
  }
};

// 两棵树的键语义不同，但根节点均按物理位置访问。
using lba_root_t = phy_tree_root_t;
using backref_root_t = phy_tree_root_t;

/**
 * root_t
 *
 * Contains information required to find metadata roots.
 * TODO: generalize this to permit more than one lba_manager implementation
 */
// 根块集中保存两棵物理树和上层逻辑元数据的入口。
struct __attribute__((packed)) root_t {
  // 反向映射根用于按物理位置追踪区间归属。
  backref_root_t backref_root;          // Backref tree root
  // 逻辑地址根用于从逻辑键查找映射。
  lba_root_t lba_root;                  // LBA tree root
  // 元集合的对象节点入口保留逻辑地址。
  laddr_le_t meta_onode_root;           // Meta Collection root
  // 集合映射同时需要区间位置和长度。
  coll_root_le_t collection_root;       // Collection map extent
  // 根元数据块通过逻辑地址访问。
  laddr_le_t meta;                      // RootMetaBlock root

  root_t() = default;

  // 记录落位时只需修正两个物理根，逻辑键不随写入位置改变。
  void adjust_addrs_from_base(paddr_t base) {
    lba_root.adjust_addrs_from_base(base);
    backref_root.adjust_addrs_from_base(base);
  }
};

// 分配日志按物理范围记录新增或退役的区间。
struct alloc_blk_t {
  // 有效条目必须覆盖非零字节，默认构造仅用于后续填充。
  alloc_blk_t(
    const paddr_t& paddr,
    const laddr_t& laddr,
    extent_len_t len,
    extent_types_t type)
    : paddr(paddr), laddr(laddr), len(len), type(type) {
    assert(len > 0);
  }

  explicit alloc_blk_t() = default;

  // 物理起点可在重放时由记录基址展开。
  paddr_t paddr = P_ADDR_NULL;
  // 新增条目携带逻辑键，退役条目以空键表示。
  laddr_t laddr = L_ADDR_NULL;
  // 范围长度按字节计，和物理起点共同确定边界。
  extent_len_t len = 0;
  // 类型用于区分普通反向映射和反向映射树节点自身。
  extent_types_t type = extent_types_t::ROOT;
  // 将范围和类型一起编码，重放时无需重新读取区间内容。
  DENC(alloc_blk_t, v, p) {
    DENC_START(1, 1, p);
    denc(v.paddr, p);
    denc(v.laddr, p);
    denc(v.len, p);
    denc(v.type, p);
    DENC_FINISH(p);
  }

  // 新增反向映射必须提供可跟踪类型和非空逻辑键。
  static alloc_blk_t create_alloc(
      const paddr_t& paddr,
      const laddr_t& laddr,
      extent_len_t len,
      extent_types_t type) {
    assert(is_backref_mapped_type(type));
    assert(laddr != L_ADDR_NULL);
    return alloc_blk_t(paddr, laddr, len, type);
  }

  // 退役只需旧物理范围，也允许记录反向映射树节点的释放。
  static alloc_blk_t create_retire(
      const paddr_t& paddr,
      extent_len_t len,
      extent_types_t type) {
    assert(is_backref_mapped_type(type) ||
	   is_backref_node(type));
    // 空逻辑键表明该范围不再建立正向关联。
    return alloc_blk_t(paddr, L_ADDR_NULL, len, type);
  }
};

// use absolute address
// 同一批物理范围共享一个分配操作，作为分配增量载荷写入日志。
struct alloc_delta_t {
  // 设置表示登记新范围，清除表示撤销旧范围。
  enum class op_types_t : uint8_t {
    NONE = 0,
    SET = 1,
    CLEAR = 2
  };
  // 每个元素独立给出起点、字节长度和类型。
  std::vector<alloc_blk_t> alloc_blk_ranges;
  // 未指定操作前不能把空批次解释成分配或退役。
  op_types_t op = op_types_t::NONE;

  alloc_delta_t() = default;

  // 先编码范围列表，再编码整批操作类型。
  DENC(alloc_delta_t, v, p) {
    DENC_START(1, 1, p);
    denc(v.alloc_blk_ranges, p);
    denc(v.op, p);
    DENC_FINISH(p);
  }
};

// 记录元数据中的区间描述只保留定位数据所需的信息。
struct extent_info_t {
  // 类型区分数据区间和各类元数据节点。
  extent_types_t type = extent_types_t::NONE;
  // 非逻辑区间沿用空键。
  laddr_t addr = L_ADDR_NULL;
  // 解码时累加字节长度以定位下一条记录的数据起点。
  extent_len_t len = 0;

  extent_info_t() = default;
  // 从完整区间取实际缓冲区长度，避免复制载荷。
  extent_info_t(const extent_t &et)
    : type(et.type), addr(et.addr),
      len(et.bl.length())
  {}

  // 固定布局使重放方可按描述符数跳到增量区。
  DENC(extent_info_t, v, p) {
    DENC_START(1, 1, p);
    denc(v.type, p);
    denc(v.addr, p);
    denc(v.len, p);
    DENC_FINISH(p);
  }
};
std::ostream &operator<<(std::ostream &out, const extent_info_t &header);

// 段标记用于区分同一物理位置不同轮次留下的内容。
using segment_nonce_t = uint32_t;
// 生成标记时强制置最高位，使其与零值区分。
inline constexpr segment_nonce_t SEGMENT_NONCE_MASK =
  (std::numeric_limits<segment_nonce_t>::max() >> 1) + 1;

/**
 * Segment header
 *
 * Every segment contains and encode segment_header_t in the first block.
 * Our strategy for finding the journal replay point is:
 * 1) Find the segment with the highest journal_segment_seq
 * 2) Get dirty_tail and alloc_tail from the segment header
 * 3) Scan forward to update tails from journal_tail_delta_t
 * 4) Replay from the latest tails
 */
// 首块保存开段身份和当时的重放起点，后续尾增量可更新这些起点。
struct segment_header_t {
  // 此处记录开段时的系统时间，单位为毫秒。
  mod_time_point_t modify_time;

  // 段序号在对应段类型内标识本次写入轮次。
  segment_seq_t segment_seq;
  segment_id_t physical_segment_id; // debugging

  // 日志段保存脏区间重放起点，带外段使用空位置。
  journal_seq_t dirty_tail;
  // 分配重放起点单独保存，可与脏区间进度不同。
  journal_seq_t alloc_tail;
  // 扫描记录组时用该值排除同一段内的旧内容。
  segment_nonce_t segment_nonce;

  // 区分承载事务日志的段和带外写入段。
  segment_type_t type;

  // 数据类别与代次共同描述当前段的放置归属。
  data_category_t category;
  // 保存放置决策后的写入代次。
  rewrite_gen_t generation;

  // 恢复时据此选择日志或带外段的处理路径。
  segment_type_t get_type() const {
    return type;
  }

  // 比较整个段头时身份、重放位置和放置信息都参与。
  bool operator==(const segment_header_t &) const = default;

  // 按固定顺序保存开段快照，先写脏尾再写分配尾。
  DENC(segment_header_t, v, p) {
    DENC_START(1, 1, p);
    denc(v.modify_time, p);
    denc(v.segment_seq, p);
    denc(v.physical_segment_id, p);
    denc(v.dirty_tail, p);
    denc(v.alloc_tail, p);
    denc(v.segment_nonce, p);
    denc(v.type, p);
    denc(v.category, p);
    denc(v.generation, p);
    DENC_FINISH(p);
  }
};
std::ostream &operator<<(std::ostream &out, const segment_header_t &header);

// 空段头使用无效序号、空位置和未指定类别。
inline constexpr segment_header_t NULL_SEGMENT_HEADER =
  segment_header_t{
    std::numeric_limits<mod_time_point_t>::max(),
    NULL_SEG_SEQ,
    NULL_SEG_ID,
    JOURNAL_SEQ_NULL,
    JOURNAL_SEQ_NULL,
    0,
    segment_type_t::NULL_SEG,
    data_category_t::NUM,
    NULL_GENERATION
  };

// 正常关闭时写入段尾，保存本轮身份和区间修改时间汇总。
struct segment_tail_t {
  // 与段头序号对应，便于识别关闭的是哪一轮。
  segment_seq_t segment_seq;
  segment_id_t physical_segment_id; // debugging

  // 复用物理段后旧段尾可能残留，需核对本轮标记。
  segment_nonce_t segment_nonce;

  // 关闭时沿用开段确定的段类型。
  segment_type_t type;

  // 汇总段内区间修改时间，单位为毫秒。
  mod_time_point_t modify_time;
  // 记录参与时间汇总的区间个数，空段取零。
  std::size_t num_extents;

  // 读取段尾时可直接取得对应的段类别。
  segment_type_t get_type() const {
    return type;
  }

  // 先编码身份字段，再保存时间及区间数量。
  DENC(segment_tail_t, v, p) {
    DENC_START(1, 1, p);
    denc(v.segment_seq, p);
    denc(v.physical_segment_id, p);
    denc(v.segment_nonce, p);
    denc(v.type, p);
    denc(v.modify_time, p);
    denc(v.num_extents, p);
    DENC_FINISH(p);
  }
};
std::ostream &operator<<(std::ostream &out, const segment_tail_t &tail);

// 空段尾以无效序号和空段类型标识。
inline constexpr segment_tail_t NULL_SEGMENT_TAIL =
  segment_tail_t{
    NULL_SEG_SEQ,
    NULL_SEG_ID,
    0,
    segment_type_t::NULL_SEG,
    std::numeric_limits<mod_time_point_t>::max(),
    0
  };

// 区分前台读写、两种日志裁剪、分层清理和跨层迁移。
enum class transaction_type_t : uint8_t {
  MUTATE = 0,
  READ, // including weak and non-weak read transactions
  // 脏区间回写与分配映射整理分别推进各自的日志尾。
  TRIM_DIRTY,
  TRIM_ALLOC,
  // 主层和冷层清理分别标记事务来源。
  CLEANER_MAIN,
  CLEANER_COLD,
  // 提升与降级都可能搬迁现有区间。
  PROMOTE,
  DEMOTE,
  MAX
};

// 枚举末端兼作空来源，不属于可提交的事务。
static constexpr auto TRANSACTION_TYPE_NULL = transaction_type_t::MAX;

static constexpr auto TRANSACTION_TYPE_MAX = static_cast<std::size_t>(
    transaction_type_t::MAX);

std::ostream &operator<<(std::ostream &os, transaction_type_t type);

// 判断来源是否落在有效枚举范围内。
constexpr bool is_valid_transaction(transaction_type_t type) {
  return type < transaction_type_t::MAX;
}

// 只有前台修改和读取属于用户事务。
constexpr bool is_user_transaction(transaction_type_t type) {
  return type <= transaction_type_t::READ;
}

// 后台来源从脏区间裁剪开始，排除末端哨兵。
constexpr bool is_background_transaction(transaction_type_t type) {
  return (type >= transaction_type_t::TRIM_DIRTY &&
          type < transaction_type_t::MAX);
}

// 脏区间裁剪需要重写，单纯整理分配映射不在此列。
constexpr bool is_rewrite_transaction(transaction_type_t type) {
  return type == transaction_type_t::TRIM_DIRTY ||
    type == transaction_type_t::CLEANER_MAIN ||
    type == transaction_type_t::CLEANER_COLD ||
    type == transaction_type_t::DEMOTE ||
    type == transaction_type_t::PROMOTE;
}

// 两类裁剪都可能推进日志可回收边界。
constexpr bool is_trim_transaction(transaction_type_t type) {
  return (type == transaction_type_t::TRIM_DIRTY ||
      type == transaction_type_t::TRIM_ALLOC);
}

// 前台修改和所有后台事务都按可修改路径处理。
constexpr bool is_modify_transaction(transaction_type_t type) {
  return (type == transaction_type_t::MUTATE ||
      is_background_transaction(type));
}

// Note: It is possible to statically introduce structs for OOL, which must be
// more efficient, but that requires to specialize the RecordSubmitter as well.
// Let's delay this optimization until necessary.
// 日志记录需要元数据，带外记录只写完整区间载荷。
enum class record_type_t {
  JOURNAL = 0,
  OOL, // no header, no metadata, so no padding
  MAX
};
std::ostream &operator<<(std::ostream&, const record_type_t&);

static constexpr auto RECORD_TYPE_NULL = record_type_t::MAX;

// 单条记录分别累计描述信息和完整区间的字节开销。
struct record_size_t {
  // 必须先指定记录类型才能计算头部开销。
  record_type_t record_type = RECORD_TYPE_NULL; // must not be NULL in use
  // 这里累计区间描述和增量，不含记录头或对齐填充。
  extent_len_t plain_mdlength = 0; // mdlength without the record header
  // 完整区间的数据字节数决定下一条记录的数据偏移。
  extent_len_t dlength = 0;

  // 返回包含单条记录头的未对齐元数据长度。
  extent_len_t get_raw_mdlength() const;

  // 空记录按两类载荷判断，日志记录头仍可占空间。
  bool is_empty() const {
    return plain_mdlength == 0 &&
           dlength == 0;
  }

  // 已知区间长度即可预估新增描述和数据的开销。
  void account_extent(extent_len_t extent_len);

  // 实际追加时以缓冲区长度作为数据大小。
  void account(const extent_t& extent) {
    account_extent(extent.bl.length());
  }

  // 增量编码全部计入元数据。
  void account(const delta_info_t& delta);

  bool operator==(const record_size_t &) const = default;
};
std::ostream &operator<<(std::ostream&, const record_size_t&);

// 一条记录聚合同一事务来源的完整区间和增量。
struct record_t {
  // 两种记录都保留事务来源，只有日志记录把它写入记录头。
  transaction_type_t trans_type = TRANSACTION_TYPE_NULL;
  // 完整区间按追加顺序进入数据区。
  std::vector<extent_t> extents;
  // 增量按追加顺序进入元数据末部。
  std::vector<delta_info_t> deltas;
  // 追加时同步记账，供提交前估算批次长度。
  record_size_t size;
  // 完整区间贡献修改时间，若仍为空，缓存准备日志记录时会补入提交时间。
  sea_time_point modify_time = NULL_TIME;

  // 创建时同时指定记录布局和事务来源。
  record_t(record_type_t r_type,
           transaction_type_t t_type)
  : trans_type{t_type} {
    assert(r_type != RECORD_TYPE_NULL);
    size.record_type = r_type;
  }

  // unit test only
  record_t() {
    trans_type = transaction_type_t::MUTATE;
    size.record_type = record_type_t::JOURNAL;
  }

  // unit test only
  record_t(std::vector<extent_t>&& _extents,
           std::vector<delta_info_t>&& _deltas) {
    trans_type = transaction_type_t::MUTATE;
    size.record_type = record_type_t::JOURNAL;
    auto modify_time = seastar::lowres_system_clock::now();
    for (auto& e: _extents) {
      push_back(std::move(e), modify_time);
    }
    for (auto& d: _deltas) {
      push_back(std::move(d));
    }
  }

  // 两个列表都为空才是无载荷记录。
  bool is_empty() const {
    return extents.size() == 0 &&
           deltas.size() == 0;
  }

  // 只统计增量载荷字节数，不含序列化描述开销。
  std::size_t get_delta_size() const {
    assert(size.record_type < record_type_t::MAX);
    // 带外记录禁止附带增量，直接返回零。
    if (size.record_type == record_type_t::OOL) {
      // OOL won't contain metadata
      assert(deltas.size() == 0);
      return 0;
    }
    // JOURNAL
    // 逐项累加变更缓冲区长度，不计完整区间数据。
    auto delta_size = std::accumulate(
        deltas.begin(), deltas.end(), 0,
        [](uint64_t sum, auto& delta) {
          return sum + delta.bl.length();
        }
    );
    return delta_size;
  }

  // 接管区间前先用其修改时间和长度更新记录摘要。
  void push_back(extent_t&& extent, sea_time_point &t) {
    ceph_assert(t != NULL_TIME);
    // 首个区间直接建立时间基准，不能把空时间纳入平均。
    if (extents.size() == 0) {
      assert(modify_time == NULL_TIME);
      modify_time = t;
    } else {
      // 用已有区间个数作为旧均值权重，新区间权重为一。
      modify_time = get_average_time(modify_time, extents.size(), t, 1);
    }
    // 移动缓冲区前先读取长度，确保记账与写入顺序一致。
    size.account(extent);
    extents.push_back(std::move(extent));
  }

  // 增量先按实际编码大小记账，再移交给记录。
  void push_back(delta_info_t&& delta) {
    size.account(delta);
    deltas.push_back(std::move(delta));
  }
};
std::ostream &operator<<(std::ostream&, const record_t&);

// 单条记录头提供拆分组内描述符与增量所需的计数。
struct record_header_t {
  // 来源标记保留该条记录对应的事务类别。
  transaction_type_t type;
  // 增量数决定重放时为本记录读取多少项变更。
  uint32_t deltas;              // number of deltas
  // 区间数决定本记录在连续描述符列表中的跨度。
  uint32_t extents;             // number of extents
  // 修改时间以毫秒保存，解码后配给该条记录的各个增量。
  mod_time_point_t modify_time;

  // 编码顺序固定，扫描时可按记录数跳过整个头部数组。
  DENC(record_header_t, v, p) {
    DENC_START(1, 1, p);
    denc(v.type, p);
    denc(v.deltas, p);
    denc(v.extents, p);
    denc(v.modify_time, p);
    DENC_FINISH(p);
  }
};
std::ostream &operator<<(std::ostream&, const record_header_t&);

// 组头使扫描器能从首块判断整组长度和已知提交进度。
struct record_group_header_t {
  // 记录数决定紧随元数据校验槽之后的记录头数组大小。
  uint32_t      records;
  // 对齐后的元数据字节数也是从组首到首条数据的距离。
  extent_len_t  mdlength;       // block aligned, length of metadata
  // 数据字节数与元数据字节数相加得到下一组位置。
  extent_len_t  dlength;        // block aligned, length of data
  // 分段日志核对开段标记，环形日志核对日志头的 magic，回绕轮次另行检查。
  segment_nonce_t segment_nonce;// nonce of containing segment
  // 反映提交本组时已知的历史进度，不能单凭此字段认定本组写完。
  journal_seq_t committed_to;   // records prior to committed_to have been
                                // fully written, maybe in another segment.
  // 数据校验值放入组头，元数据校验值另存于头后。
  checksum_t data_crc;          // crc of data payload


  // 组头本身参与元数据校验，后接的校验槽跳过。
  DENC(record_group_header_t, v, p) {
    DENC_START(1, 1, p);
    denc(v.records, p);
    denc(v.mdlength, p);
    denc(v.dlength, p);
    denc(v.segment_nonce, p);
    denc(v.committed_to, p);
    denc(v.data_crc, p);
    DENC_FINISH(p);
  }
};
std::ostream& operator<<(std::ostream&, const record_group_header_t&);

// 以整组为单位计算一次头部和块对齐开销。
struct record_group_size_t {
  // 第一条记录确定组的布局，后续记录必须相同。
  record_type_t record_type = RECORD_TYPE_NULL; // must not be NULL in use
  // 累加各条记录含记录头的原始元数据字节数。
  extent_len_t plain_mdlength = 0; // mdlength without the group header
  // 组内所有完整区间的数据字节总量。
  extent_len_t dlength = 0;
  // 零表示尚未确定设备块大小，首条记录入组时设置。
  extent_len_t block_size = 0;

  record_group_size_t() = default;
  // 用首条记录初始化批次时复用追加路径的约束。
  record_group_size_t(
      const record_size_t& rsize,
      extent_len_t block_size) {
    account(rsize, block_size);
  }

  // 返回含组头和校验槽、尚未补零的元数据长度。
  extent_len_t get_raw_mdlength() const;

  // 计算磁盘上数据区相对组首的实际字节偏移。
  extent_len_t get_mdlength() const {
    assert(block_size > 0);
    assert(record_type < record_type_t::MAX);
    // 日志元数据只在整组末尾向上对齐到设备块。
    if (record_type == record_type_t::JOURNAL) {
      return p2roundup(get_raw_mdlength(), block_size);
    } else {
      // OOL won't contain metadata
      // 带外组没有元数据，也不需要为头部填充。
      assert(get_raw_mdlength() == 0);
      return 0;
    }
  }

  // 总写入长度由已对齐的元数据和本身对齐的数据组成。
  extent_len_t get_encoded_length() const {
    assert(block_size > 0);
    assert(dlength % block_size == 0);
    return get_mdlength() + dlength;
  }

  // 在副本上试算追加结果，供提交方决定是否还能合批。
  record_group_size_t get_encoded_length_after(
      const record_size_t& rsize,
      extent_len_t block_size) const {
    record_group_size_t tmp = *this;
    tmp.account(rsize, block_size);
    return tmp;
  }

  // 原始字节数除以实际写入字节数，反映对齐填充造成的空间开销。
  double get_fullness() const {
    assert(block_size > 0);
    return ((double)(get_raw_mdlength() + dlength) /
            get_encoded_length());
  }

  // 按统一的块大小合并一条记录的长度信息。
  void account(const record_size_t& rsize,
               extent_len_t block_size);

  bool operator==(const record_group_size_t &) const = default;
};
std::ostream& operator<<(std::ostream&, const record_group_size_t&);

// 批次拥有待编码的各条记录，并维护与列表同步的长度摘要。
struct record_group_t {
  // 顺序决定各条记录在组内的数据基址。
  std::vector<record_t> records;
  // 提交前可直接取得整组的预计磁盘占用。
  record_group_size_t size;

  record_group_t() = default;
  // 从单条记录构造时也执行同样的长度检查。
  record_group_t(
      record_t&& record,
      extent_len_t block_size) {
    push_back(std::move(record), block_size);
  }

  // 返回记录条数，字节数需查询长度摘要。
  std::size_t get_size() const {
    return records.size();
  }

  // 在转移记录所有权之前先把它的开销加入批次。
  void push_back(
      record_t&& record,
      extent_len_t block_size) {
    size.account(record.size, block_size);
    records.push_back(std::move(record));
    // 组长度必须能用段内偏移表示，实际剩余空间由提交方判断。
    assert(size.get_encoded_length() < SEGMENT_OFF_MAX);
  }

  // 预留记录列表容量，不会改变已接收的记录条数。
  void reserve(std::size_t limit) {
    records.reserve(limit);
  }

  // 清空时同时重置类型和块大小，下一批由首条记录重新确定。
  void clear() {
    records.clear();
    size = {};
  }
};
std::ostream& operator<<(std::ostream&, const record_group_t&);

// 单条日志记录也按组格式编码，接管传入的记录。
ceph::bufferlist encode_record(
  record_t&& record,
  extent_len_t block_size,
  const journal_seq_t& committed_to,
  segment_nonce_t current_segment_nonce);

// 编码会消费并清空输入组，返回值仍需由提交方写入设备。
ceph::bufferlist encode_records(
  record_group_t& record_group,
  const journal_seq_t& committed_to,
  segment_nonce_t current_segment_nonce);

// 组头解码失败或日志后端提供的标记不符时返回空值。
std::optional<record_group_header_t>
try_decode_records_header(
    const ceph::bufferlist& header_bl,
    segment_nonce_t expected_nonce);

// 调用者提供完整的对齐元数据区供校验。
bool validate_records_metadata(
    const ceph::bufferlist& md_bl);

// 数据区独立与组头中的校验值比对。
bool validate_records_data(
    const record_group_header_t& header,
    const ceph::bufferlist& data_bl);

// 解出的每条记录头与其区间描述符保持对应。
struct record_extent_infos_t {
  // 保留头部以便继续提取增量数量和时间。
  record_header_t header;
  // 描述符顺序与数据区中各区间的顺序一致。
  std::vector<extent_info_t> extent_infos;
};
// 任一描述符解码失败都不返回部分列表。
std::optional<std::vector<record_extent_infos_t> >
try_decode_extent_infos(
    const record_group_header_t& header,
    const ceph::bufferlist& md_bl);
// 从组头给出的记录数恢复连续记录头数组。
std::optional<std::vector<record_header_t>>
try_decode_record_headers(
    const record_group_header_t& header,
    const ceph::bufferlist& md_bl);

// 重放单位保留一条记录自己的数据起点和带时间的增量。
struct record_deltas_t {
  // 用该基址解析本条记录中的记录相对引用。
  paddr_t record_block_base;
  // 每项将记录修改时间和实际增量一起交给重放处理器。
  std::vector<std::pair<sea_time_point, delta_info_t>> deltas;
};
// 从首条数据基址开始按区间长度推进，失败时整组返回空值。
std::optional<std::vector<record_deltas_t> >
try_decode_deltas(
    const record_group_header_t& header,
    const ceph::bufferlist& md_bl,
    paddr_t record_block_base);

// 一次写入的日志范围可由同批多条记录共享。
struct write_result_t {
  // 起始位置指向整组开头，包含元数据部分。
  journal_seq_t start_seq;
  // 长度覆盖本次写入的所有字节。
  extent_len_t length;

  // 用同轮起点加总长度得到右开边界，此处不执行换段或回绕。
  journal_seq_t get_end_seq() const {
    return journal_seq_t{
      start_seq.segment_seq,
      start_seq.offset.add_offset(length)};
  }
};
std::ostream& operator<<(std::ostream&, const write_result_t&);

// 提交回调同时需要本条数据基址和整组写入范围。
struct record_locator_t {
  // 合批提交成功后，组首加对齐元数据长度和前序记录的数据长度，得到本条数据基址。
  paddr_t record_block_base;
  // 同组记录共用写入结果，日志进度按组推进。
  write_result_t write_result;
};
std::ostream& operator<<(std::ostream&, const record_locator_t&);

/// scan segment for end incrementally
// 扫描游标把发现有效组头与确认数据可消费分成两个阶段。
struct scan_valid_records_cursor {
  // 读不到下一个有效组头时停止向前探查，环形日志回绕探查前会清除此标志。
  bool last_valid_header_found = false;
  // 指向下一次尝试读取的组头，可能领先于已消费位置。
  journal_seq_t seq;
  // 边界非空且队首起点不晚于它时，扫描器无需另读数据区即可交给处理器。
  journal_seq_t last_committed;
  // 每弹出一组递增一次，组内多条记录只计一次。
  std::size_t num_consumed_records = 0;
  // 首次读取组头按设备块大小发起，需由扫描方设置。
  extent_len_t block_size = 0;

  // 暂存已通过元数据检查但尚未完成消费的记录组。
  struct found_record_group_t {
    // 保存入队前的组首位置，后续读取数据时加上元数据长度。
    paddr_t offset;
    // 组头提供数据区长度和待核验的校验值。
    record_group_header_t header;
    // 保留元数据缓冲区供异步处理器解码。
    bufferlist mdbuffer;

    // 按常量引用复制列表，队列持有自己的缓冲区引用，入队后无需保留调用者的列表。
    found_record_group_t(
      paddr_t offset,
      const record_group_header_t &header,
      const bufferlist &mdbuffer)
      : offset(offset), header(header), mdbuffer(mdbuffer) {}
  };
  // 停止探查后逐组校验剩余数据，首个校验失败的组及其后继一起丢弃。
  std::deque<found_record_group_t> pending_record_groups;

  // 停止探查且队列已空才算扫完当前范围，耗尽字节预算只会让扫描提前返回。
  bool is_complete() const {
    return last_valid_header_found && pending_record_groups.empty();
  }

  // 分段扫描可从下一读取位置取得当前物理段号。
  segment_id_t get_segment_id() const {
    return seq.offset.as_seg_paddr().get_segment_id();
  }

  // 返回段内字节位置，供边界检查使用。
  segment_off_t get_segment_offset() const {
    return seq.offset.as_seg_paddr().get_segment_off();
  }

  // 取得扫描器读取和校验头部所需的块大小。
  extent_len_t get_block_size() const {
    return block_size;
  }

  // 在当前轮次内按字节前移，切换轮次由外层扫描路径负责。
  void increment_seq(segment_off_t off) {
    seq.offset = seq.offset.add_offset(off);
  }

  // 接收有效元数据并推进读取位置，此时处理器尚未确认消费。
  void emplace_record_group(const record_group_header_t&, ceph::bufferlist&&);

  // 处理器异步成功后才弹出队首，失败时扫描器向调用方返回错误，不自动重试。
  void pop_record_group() {
    assert(!pending_record_groups.empty());
    // 计数跟随出队动作，不能用它推断已读取的记录头总数。
    ++num_consumed_records;
    pending_record_groups.pop_front();
  }

  // 从指定日志位置开始，初始队列为空且尚未找到有效前缀末端。
  scan_valid_records_cursor(
    journal_seq_t seq)
    : seq(seq) {}
};
std::ostream& operator<<(std::ostream&, const scan_valid_records_cursor&);

template <typename CounterT>
using counter_by_src_t = std::array<CounterT, TRANSACTION_TYPE_MAX>;

template <typename CounterT>
CounterT& get_by_src(
    counter_by_src_t<CounterT>& counters_by_src,
    transaction_type_t src) {
  assert(static_cast<std::size_t>(src) < counters_by_src.size());
  return counters_by_src[static_cast<std::size_t>(src)];
}

template <typename CounterT>
const CounterT& get_by_src(
    const counter_by_src_t<CounterT>& counters_by_src,
    transaction_type_t src) {
  assert(static_cast<std::size_t>(src) < counters_by_src.size());
  return counters_by_src[static_cast<std::size_t>(src)];
}

template <typename CounterT>
void add_srcs(counter_by_src_t<CounterT>& base,
              const counter_by_src_t<CounterT>& by) {
  for (std::size_t i=0; i<TRANSACTION_TYPE_MAX; ++i) {
    base[i] += by[i];
  }
}

template <typename CounterT>
void minus_srcs(counter_by_src_t<CounterT>& base,
                const counter_by_src_t<CounterT>& by) {
  for (std::size_t i=0; i<TRANSACTION_TYPE_MAX; ++i) {
    base[i] -= by[i];
  }
}

template <typename CounterT>
using counter_by_extent_t = std::array<CounterT, EXTENT_TYPES_MAX>;

template <typename CounterT>
CounterT& get_by_ext(
    counter_by_extent_t<CounterT>& counters_by_ext,
    extent_types_t ext) {
  auto index = static_cast<uint8_t>(ext);
  assert(index < EXTENT_TYPES_MAX);
  return counters_by_ext[index];
}

template <typename CounterT>
const CounterT& get_by_ext(
    const counter_by_extent_t<CounterT>& counters_by_ext,
    extent_types_t ext) {
  auto index = static_cast<uint8_t>(ext);
  assert(index < EXTENT_TYPES_MAX);
  return counters_by_ext[index];
}

struct grouped_io_stats {
  uint64_t num_io = 0;
  uint64_t num_io_grouped = 0;

  double average() const {
    return static_cast<double>(num_io_grouped)/num_io;
  }

  bool is_empty() const {
    return num_io == 0;
  }

  void add(const grouped_io_stats &o) {
    num_io += o.num_io;
    num_io_grouped += o.num_io_grouped;
  }

  void minus(const grouped_io_stats &o) {
    num_io -= o.num_io;
    num_io_grouped -= o.num_io_grouped;
  }

  void increment(uint64_t num_grouped_io) {
    add({1, num_grouped_io});
  }
};

struct device_stats_t {
  uint64_t num_io = 0;
  uint64_t total_depth = 0;
  uint64_t total_bytes = 0;

  void add(const device_stats_t& other) {
    num_io += other.num_io;
    total_depth += other.total_depth;
    total_bytes += other.total_bytes;
  }
};

struct trans_writer_stats_t {
  uint64_t num_records = 0;
  uint64_t metadata_bytes = 0;
  uint64_t data_bytes = 0;

  bool is_empty() const {
    return num_records == 0;
  }

  uint64_t get_total_bytes() const {
    return metadata_bytes + data_bytes;
  }

  trans_writer_stats_t&
  operator+=(const trans_writer_stats_t& o) {
    num_records += o.num_records;
    metadata_bytes += o.metadata_bytes;
    data_bytes += o.data_bytes;
    return *this;
  }

  trans_writer_stats_t&
  operator-=(const trans_writer_stats_t& o) {
    num_records -= o.num_records;
    metadata_bytes -= o.metadata_bytes;
    data_bytes -= o.data_bytes;
    return *this;
  }
};
struct tw_stats_printer_t {
  double seconds;
  const trans_writer_stats_t &stats;
};
std::ostream& operator<<(std::ostream&, const tw_stats_printer_t&);

struct writer_stats_t {
  grouped_io_stats record_batch_stats;
  grouped_io_stats io_depth_stats;
  uint64_t record_group_padding_bytes = 0;
  uint64_t record_group_metadata_bytes = 0;
  uint64_t data_bytes = 0;
  counter_by_src_t<trans_writer_stats_t> stats_by_src;

  bool is_empty() const {
    return io_depth_stats.is_empty();
  }

  uint64_t get_total_bytes() const {
    return record_group_padding_bytes +
           record_group_metadata_bytes +
           data_bytes;
  }

  void add(const writer_stats_t &o) {
    record_batch_stats.add(o.record_batch_stats);
    io_depth_stats.add(o.io_depth_stats);
    record_group_padding_bytes += o.record_group_padding_bytes;
    record_group_metadata_bytes += o.record_group_metadata_bytes;
    data_bytes += o.data_bytes;
    add_srcs(stats_by_src, o.stats_by_src);
  }

  void minus(const writer_stats_t &o) {
    record_batch_stats.minus(o.record_batch_stats);
    io_depth_stats.minus(o.io_depth_stats);
    record_group_padding_bytes -= o.record_group_padding_bytes;
    record_group_metadata_bytes -= o.record_group_metadata_bytes;
    data_bytes -= o.data_bytes;
    minus_srcs(stats_by_src, o.stats_by_src);
  }
};
struct writer_stats_printer_t {
  double seconds;
  const writer_stats_t &stats;
};
std::ostream& operator<<(std::ostream&, const writer_stats_printer_t&);

struct shard_stats_t {
  // transaction_type_t::MUTATE
  uint64_t io_num = 0;
  uint64_t repeat_io_num = 0;
  uint64_t pending_io_num = 0;
  uint64_t starting_io_num = 0;
  uint64_t waiting_throttler_io_num = 0;
  uint64_t processing_inlock_io_num = 0;
  uint64_t processing_postlock_io_num = 0;

  // transaction_type_t::READ
  uint64_t read_num = 0;
  uint64_t repeat_read_num = 0;
  uint64_t pending_read_num = 0;

  uint64_t writer_ungated_commits = 0;
  uint64_t writer_overcommits = 0;

  // transaction_type_t::TRIM_DIRTY~CLEANER_COLD
  uint64_t pending_bg_num = 0;
  uint64_t trim_alloc_num = 0;
  uint64_t repeat_trim_alloc_num = 0;
  uint64_t trim_dirty_num = 0;
  uint64_t repeat_trim_dirty_num = 0;
  uint64_t cleaner_main_num = 0;
  uint64_t repeat_cleaner_main_num = 0;
  uint64_t cleaner_cold_num = 0;
  uint64_t repeat_cleaner_cold_num = 0;

  uint64_t flush_num = 0;
  uint64_t pending_flush_num = 0;

  uint64_t get_bg_num() const {
    return trim_alloc_num +
           trim_dirty_num +
           cleaner_main_num +
           cleaner_cold_num;
  }

  uint64_t get_repeat_bg_num() const {
    return repeat_trim_alloc_num +
           repeat_trim_dirty_num +
           repeat_cleaner_main_num +
           repeat_cleaner_cold_num;
  }

  void add(const shard_stats_t &o) {
    io_num += o.io_num;
    repeat_io_num += o.repeat_io_num;
    pending_io_num += o.pending_io_num;
    starting_io_num += o.starting_io_num;
    waiting_throttler_io_num += o.waiting_throttler_io_num;
    processing_inlock_io_num += o.processing_inlock_io_num;
    processing_postlock_io_num += o.processing_postlock_io_num;

    read_num += o.read_num;
    repeat_read_num += o.repeat_read_num;
    pending_read_num += o.pending_read_num;

    writer_ungated_commits += o.writer_ungated_commits;
    writer_overcommits += o.writer_overcommits;

    pending_bg_num += o.pending_bg_num;
    trim_alloc_num += o.trim_alloc_num;
    repeat_trim_alloc_num += o.repeat_trim_alloc_num;
    trim_dirty_num += o.trim_dirty_num;
    repeat_trim_dirty_num += o.repeat_trim_dirty_num;
    cleaner_main_num += o.cleaner_main_num;
    repeat_cleaner_main_num += o.repeat_cleaner_main_num;
    cleaner_cold_num += o.cleaner_cold_num;
    repeat_cleaner_cold_num += o.repeat_cleaner_cold_num;

    flush_num += o.flush_num;
    pending_flush_num += o.pending_flush_num;
  }

  void minus(const shard_stats_t &o) {
    // realtime(e.g. pending) stats are not related
    io_num -= o.io_num;
    repeat_io_num -= o.repeat_io_num;
    read_num -= o.read_num;
    repeat_read_num -= o.repeat_read_num;
    writer_ungated_commits -= o.writer_ungated_commits;
    writer_overcommits -= o.writer_overcommits;
    trim_alloc_num -= o.trim_alloc_num;
    repeat_trim_alloc_num -= o.repeat_trim_alloc_num;
    trim_dirty_num -= o.trim_dirty_num;
    repeat_trim_dirty_num -= o.repeat_trim_dirty_num;
    cleaner_main_num -= o.cleaner_main_num;
    repeat_cleaner_main_num -= o.repeat_cleaner_main_num;
    cleaner_cold_num -= o.cleaner_cold_num;
    repeat_cleaner_cold_num -= o.repeat_cleaner_cold_num;
    flush_num -= o.flush_num;
  }
};

struct cache_size_stats_t {
  uint64_t size = 0;
  uint64_t num_extents = 0;

  bool is_empty() const {
    return num_extents == 0;
  }

  double get_mb() const {
    return (size>>12)/static_cast<double>(256);
  }

  double get_avg_kb() const {
    return (size>>10)/static_cast<double>(num_extents);
  }

  void account_in(extent_len_t sz) {
    size += sz;
    ++num_extents;
  }

  void account_parital_in(extent_len_t sz) {
    size += sz;
  }

  void account_out(extent_len_t sz) {
    assert(size >= sz);
    assert(num_extents > 0);
    size -= sz;
    --num_extents;
  }

  void add(const cache_size_stats_t& o) {
    size += o.size;
    num_extents += o.num_extents;
  }

  void minus(const cache_size_stats_t& o) {
    size -= o.size;
    num_extents -= o.num_extents;
  }

  void divide_by(unsigned d) {
    size /= d;
    num_extents /= d;
  }
};
std::ostream& operator<<(std::ostream&, const cache_size_stats_t&);
struct cache_size_stats_printer_t {
  double seconds;
  const cache_size_stats_t& stats;
};
std::ostream& operator<<(std::ostream&, const cache_size_stats_printer_t&);

struct cache_io_stats_t {
  cache_size_stats_t in_sizes;
  cache_size_stats_t out_sizes;

  bool is_empty() const {
    return in_sizes.is_empty() && out_sizes.is_empty();
  }

  void add(const cache_io_stats_t& o) {
    in_sizes.add(o.in_sizes);
    out_sizes.add(o.out_sizes);
  }

  void minus(const cache_io_stats_t& o) {
    in_sizes.minus(o.in_sizes);
    out_sizes.minus(o.out_sizes);
  }

  void divide_by(unsigned d) {
    in_sizes.divide_by(d);
    out_sizes.divide_by(d);
  }
};
struct cache_io_stats_printer_t {
  double seconds;
  const cache_io_stats_t& stats;
};
std::ostream& operator<<(std::ostream&, const cache_io_stats_printer_t&);

struct dirty_io_stats_t {
  cache_size_stats_t in_sizes;
  uint64_t num_replace = 0;
  cache_size_stats_t out_sizes;
  uint64_t out_versions = 0;

  double get_avg_out_version() const {
    return out_versions/static_cast<double>(out_sizes.num_extents);
  }

  bool is_empty() const {
    return in_sizes.is_empty() &&
           num_replace == 0 &&
           out_sizes.is_empty();
  }

  void add(const dirty_io_stats_t& o) {
    in_sizes.add(o.in_sizes);
    num_replace += o.num_replace;
    out_sizes.add(o.out_sizes);
    out_versions += o.out_versions;
  }

  void minus(const dirty_io_stats_t& o) {
    in_sizes.minus(o.in_sizes);
    num_replace -= o.num_replace;
    out_sizes.minus(o.out_sizes);
    out_versions -= o.out_versions;
  }

  void divide_by(unsigned d) {
    in_sizes.divide_by(d);
    num_replace /= d;
    out_sizes.divide_by(d);
    out_versions /= d;
  }
};
struct dirty_io_stats_printer_t {
  double seconds;
  const dirty_io_stats_t& stats;
};
std::ostream& operator<<(std::ostream&, const dirty_io_stats_printer_t&);

/*
 * Doesn't account:
 *   replay
 *   rewrite
 *   retiring
 *   get_caching_extent() -- test only
 *   get_caching_extent_by_type() -- test only
 */
struct cache_access_stats_t {
  uint64_t trans_pending = 0;
  uint64_t trans_dirty = 0;
  uint64_t trans_lru = 0;
  uint64_t cache_dirty = 0;
  uint64_t cache_lru = 0;

  uint64_t load_absent = 0;
  uint64_t load_present = 0;

  uint64_t get_trans_hit() const {
    return trans_pending + trans_dirty + trans_lru;
  }

  uint64_t get_cache_hit() const {
    return cache_dirty + cache_lru;
  }

  uint64_t get_cache_access() const {
    return get_cache_hit() + load_absent;
  }

  uint64_t get_total_access() const {
    return get_trans_hit() + get_cache_access();
  }

  bool is_empty() const {
    return get_total_access() == 0;
  }

  void add(const cache_access_stats_t& o) {
    trans_pending += o.trans_pending;
    trans_dirty += o.trans_dirty;
    trans_lru += o.trans_lru;
    cache_dirty += o.cache_dirty;
    cache_lru += o.cache_lru;
    load_absent += o.load_absent;
    load_present += o.load_present;
  }

  void minus(const cache_access_stats_t& o) {
    trans_pending -= o.trans_pending;
    trans_dirty -= o.trans_dirty;
    trans_lru -= o.trans_lru;
    cache_dirty -= o.cache_dirty;
    cache_lru -= o.cache_lru;
    load_absent -= o.load_absent;
    load_present -= o.load_present;
  }

  void divide_by(unsigned d) {
    trans_pending /= d;
    trans_dirty /= d;
    trans_lru /= d;
    cache_dirty /= d;
    cache_lru /= d;
    load_absent /= d;
    load_present /= d;
  }
};
struct cache_access_stats_printer_t {
  double seconds;
  const cache_access_stats_t& stats;
};
std::ostream& operator<<(std::ostream&, const cache_access_stats_printer_t&);

struct cache_stats_t {
  cache_size_stats_t pinboard_sizes;
  cache_io_stats_t pinboard_io;
  cache_size_stats_t dirty_sizes;
  dirty_io_stats_t dirty_io;
  cache_access_stats_t access;

  void add(const cache_stats_t& o) {
    pinboard_sizes.add(o.pinboard_sizes);
    pinboard_io.add(o.pinboard_io);
    dirty_sizes.add(o.dirty_sizes);
    dirty_io.add(o.dirty_io);
    access.add(o.access);
  }
};

}

WRITE_CLASS_DENC_BOUNDED(crimson::os::seastore::seastore_meta_t)
WRITE_CLASS_DENC_BOUNDED(crimson::os::seastore::segment_id_t)
WRITE_CLASS_DENC_BOUNDED(crimson::os::seastore::laddr_t)
WRITE_CLASS_DENC_BOUNDED(crimson::os::seastore::paddr_t)
WRITE_CLASS_DENC_BOUNDED(crimson::os::seastore::journal_seq_t)
WRITE_CLASS_DENC_BOUNDED(crimson::os::seastore::delta_info_t)
WRITE_CLASS_DENC_BOUNDED(crimson::os::seastore::journal_tail_delta_t)
WRITE_CLASS_DENC_BOUNDED(crimson::os::seastore::record_header_t)
WRITE_CLASS_DENC_BOUNDED(crimson::os::seastore::record_group_header_t)
WRITE_CLASS_DENC_BOUNDED(crimson::os::seastore::extent_info_t)
WRITE_CLASS_DENC_BOUNDED(crimson::os::seastore::segment_header_t)
WRITE_CLASS_DENC_BOUNDED(crimson::os::seastore::alloc_blk_t)
WRITE_CLASS_DENC_BOUNDED(crimson::os::seastore::alloc_delta_t)
WRITE_CLASS_DENC_BOUNDED(crimson::os::seastore::segment_tail_t)

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::os::seastore::cache_access_stats_printer_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::cache_io_stats_printer_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::cache_size_stats_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::cache_size_stats_printer_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::data_category_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::delta_info_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::device_id_printer_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::dirty_io_stats_printer_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::extent_types_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::journal_seq_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::backend_type_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::journal_tail_delta_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::laddr_hint_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::laddr_offset_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::laddr_list_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::omap_root_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::paddr_list_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::paddr_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::pladdr_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::placement_hint_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::device_type_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::record_group_header_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::record_group_size_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::record_header_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::record_locator_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::record_type_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::record_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::rewrite_gen_printer_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::scan_valid_records_cursor> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::sea_time_point_printer_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::segment_header_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::segment_id_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::segment_seq_printer_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::segment_tail_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::segment_type_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::transaction_type_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::write_result_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::omap_type_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<ceph::buffer::list> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::write_policy_t> : fmt::ostream_formatter {};
#endif

namespace fmt {
template <>
struct formatter<crimson::os::seastore::laddr_t> {
  constexpr auto
  parse(format_parse_context& ctx)
  {
    return ctx.begin();
  }

  template <typename FormatContext>
  auto
  format(const crimson::os::seastore::laddr_t& laddr, FormatContext& ctx) const
  {
    if (laddr == crimson::os::seastore::L_ADDR_NULL) {
      return fmt::format_to(ctx.out(), "L_ADDR_NULL");
    }

    fmt::format_to(ctx.out(), "L0x{:x}", laddr.value);
    if (!laddr.is_global_address()) {
      fmt::format_to(
          ctx.out(), "({:x},{:x},{:x}", static_cast<int>(laddr.get_shard()),
          laddr.get_pool(), laddr.get_reversed_hash());
      if (laddr.is_object_address()) {
        fmt::format_to(
            ctx.out(), ",{:x},{:x},{:x},{:x}", laddr.get_local_object_id(),
            laddr.get_local_clone_id(), static_cast<int>(laddr.is_metadata()),
            laddr.get_offset_bytes());
      }
      fmt::format_to(ctx.out(), ")");
    }
    return ctx.out();
  }
};

} // namespace fmt

// 标准散列表使用逻辑键统一的高低位混合算法。
template <>
struct std::hash<crimson::os::seastore::laddr_t> {
  using Laddr = crimson::os::seastore::laddr_t;
  std::size_t operator()(const Laddr &laddr) const {
    return Laddr::laddr_hash_t()(laddr);
  }
};

// 同一逻辑键在另一套散列表接口下沿用相同算法。
template <>
struct boost::hash<crimson::os::seastore::laddr_t> {
  using Laddr = crimson::os::seastore::laddr_t;
  std::size_t operator()(const Laddr &laddr) const {
    return Laddr::laddr_hash_t()(laddr);
  }
};
