// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crimson/os/seastore/seastore_types.h"

#include <charconv>
#include <utility>

#include "common/hobject.h"
#include "crimson/common/log.h"

namespace {

seastar::logger& journal_logger() {
  return crimson::get_logger(ceph_subsys_seastore_journal);
}

}

namespace crimson::os::seastore {

// 对象标识的源字段宽度须与取值接口一致，写入逻辑地址时再按位域截取。
static_assert(sizeof(laddr_shard_t) == sizeof(ghobject_t().shard_id.id));
static_assert(sizeof(laddr_pool_t) == sizeof(ghobject_t().hobj.pool));
static_assert(sizeof(laddr_crush_hash_t) == sizeof(ghobject_t().hobj.get_bitwise_key_u32()));

// 对齐粒度由调用者保证非零，余数为零表示恰在边界上。
bool is_aligned(uint64_t offset, uint64_t alignment)
{
  return (offset % alignment) == 0;
}

std::ostream& operator<<(std::ostream &out, const omap_root_t &root)
{
  return out << "omap_root{addr=" << root.addr
	      << ", depth=" << root.depth
	      << ", hint=" << root.hint
	      << ", mutated=" << root.mutated
	      << "}";
}

std::ostream& operator<<(std::ostream& out, const seastore_meta_t& meta)
{
  return out << meta.seastore_id;
}

std::ostream &operator<<(std::ostream &out, const device_id_printer_t &id)
{
  auto _id = id.id;
  if (_id == DEVICE_ID_NULL) {
    return out << "Dev(NULL)";
  } else if (_id == DEVICE_ID_RECORD_RELATIVE) {
    return out << "Dev(RR)";
  } else if (_id == DEVICE_ID_BLOCK_RELATIVE) {
    return out << "Dev(BR)";
  } else if (_id == DEVICE_ID_DELAYED) {
    return out << "Dev(DELAYED)";
  } else if (_id == DEVICE_ID_FAKE) {
    return out << "Dev(FAKE)";
  } else if (_id == DEVICE_ID_ZERO) {
    return out << "Dev(ZERO)";
  } else if (_id == DEVICE_ID_ROOT) {
    return out << "Dev(ROOT)";
  } else {
    return out << "Dev(0x"
               << std::hex << (unsigned)_id << std::dec
               << ")";
  }
}

std::ostream &operator<<(std::ostream &out, const segment_id_t &segment)
{
  if (segment == NULL_SEG_ID) {
    return out << "Seg[NULL]";
  } else {
    return out << "Seg[" << device_id_printer_t{segment.device_id()}
               << ",0x" << std::hex << segment.device_segment_id() << std::dec
               << "]";
  }
}

std::ostream& operator<<(std::ostream& out, segment_type_t t)
{
  switch(t) {
  case segment_type_t::JOURNAL:
    return out << "JOURNAL";
  case segment_type_t::OOL:
    return out << "OOL";
  case segment_type_t::NULL_SEG:
    return out << "NULL_SEG";
  default:
    return out << "INVALID_SEGMENT_TYPE!";
  }
}

std::ostream& operator<<(std::ostream& out, segment_seq_printer_t seq)
{
  if (seq.seq == NULL_SEG_SEQ) {
    return out << "sseq(NULL)";
  } else {
    return out << "sseq(" << seq.seq << ")";
  }
}

template <typename T>
concept is_convertible_to_stream = std::is_convertible_v<T, std::ostream &>;

template <typename T>
concept is_streamable = requires(std::ostream &os, const T &value) {
  { os << value } -> is_convertible_to_stream;
};

template <typename T>
struct laddr_formatter_t;

template <typename T>
requires fmt::is_formattable<T>::value
struct laddr_formatter_t<T> {
  static std::ostream &format(std::ostream &out, const T &v) {
    // fmt support format __int128
    fmt::format_to(std::ostreambuf_iterator<char>(out), "L0x{:x}", v);
    return out;
  }
};
template <typename T>
requires is_streamable<T>
struct laddr_formatter_t<T> {
  static std::ostream &format(std::ostream &out, const T &v) {
    // boost uint128_t support stream operator but __int128 doesn't
    return out << "L0x" << std::hex << v << std::dec;
  }
};

std::ostream &operator<<(std::ostream &out, const laddr_t &laddr) {
  if (laddr == L_ADDR_NULL) {
    return out << "L_ADDR_NULL";
  } else {
    laddr_formatter_t<laddr_t::Unsigned>::format(out, laddr.value);
    if (!laddr.is_global_address()) {
      out << std::hex << '(' << static_cast<int>(laddr.get_shard())
	  << ',' << laddr.get_pool()
	  << ',' << laddr.get_reversed_hash();
      if (laddr.is_object_address()) {
	out << ',' << laddr.get_local_object_id()
	    << ',' << laddr.get_local_clone_id()
	    << ',' << laddr.is_metadata()
	    << ',' << laddr.get_offset_bytes();
      }
      out << ')' << std::dec;
    }
    return out;
  }
}

std::ostream &operator<<(std::ostream &out, const laddr_offset_t &laddr_offset) {
  return out << laddr_offset.get_laddr()
	     << "+0x" << std::hex << laddr_offset.get_offset() << std::dec;
}

std::ostream &operator<<(std::ostream &out, const laddr_hint_t &hint) {
  out << "laddr_hint_t(" << hint.addr << ", condition=";
  switch(hint.condition) {
  case laddr_conflict_condition_t::object_prefix_at_object_id:
    out << "object_prefix_at_object_id";
    break;
  case laddr_conflict_condition_t::clone_prefix_at_clone_id:
    out << "clone_prefix_at_clone_id";
    break;
  case laddr_conflict_condition_t::all_at_object_content:
    out << "all_at_object_content";
    break;
  case laddr_conflict_condition_t::all_at_block_offset:
    out << "all_at_block_offset";
    break;
  case laddr_conflict_condition_t::all_at_never:
    out << "all_at_never";
    break;
  default:
    __builtin_unreachable();
  }
  out << ", policy=";
  switch(hint.policy) {
  case laddr_conflict_policy_t::gen_random:
    out << "gen_random";
    break;
  case laddr_conflict_policy_t::linear_search:
    out << "linear_search";
    break;
  default:
    __builtin_unreachable();
  }
  return out << ", block_size=" << hint.block_size << ")";
}

namespace {
// 为逻辑地址候选字段提供随机数，是否已被占用仍需查映射树。
struct random_generator_t {
  // 每个线程复用自己的引擎，生成候选时无需共享可变状态。
  static random_generator_t &get() {
    static thread_local random_generator_t r{};
    return r;
  }
  // 只在本线程首次使用时播种，分布覆盖整个无符号六十四位范围。
  random_generator_t()
      : eng(std::random_device{}()),
        global(0, std::numeric_limits<uint64_t>::max()) {}
  // 引擎保存连续抽取的状态。
  std::default_random_engine eng;
  // 分布先产生宽整数，再由目标位域限制有效位数。
  std::uniform_int_distribution<uint64_t> global;
  uint64_t operator()() { return global(eng); }
};
// 把设备块大小从字节换成逻辑单元数，再生成需要清零的低位掩码。
uint64_t get_block_size_mask(uint64_t block_size) {
  // 按位对齐要求粒度为二的幂，调用方还须保证至少一个逻辑单元。
  assert(block_size != 0 && (block_size & (block_size - 1)) == 0);
  return (block_size >> laddr_t::UNIT_SHIFT) - 1;
}
// 每次重选都从本线程引擎取新值。
uint64_t rand_field() {
  return random_generator_t::get()();
}
// 清除块内逻辑单元序号，使候选起点落在设备块边界。
uint64_t rand_field_aligned(uint64_t block_size) {
  return rand_field() & (~get_block_size_mask(block_size));
}
} // namespace

#define CHECK_OBJECT_INFO(addr, shard, pool, crush)                            \
  assert(addr.match_shard_bits(shard));                                        \
  assert(addr.match_pool_bits(pool));                                          \
  assert(addr.get_reversed_hash() == crush);

// 全局元数据保留全零对象标识，只在内容字段中随机选取对齐起点。
laddr_hint_t laddr_hint_t::create_global_md_hint(extent_len_t block_size) {
  laddr_t addr = L_ADDR_MIN.with_object_content(rand_field_aligned(block_size));
  assert(addr.is_global_address());
  // 发生占用时允许映射树从候选点向后找空隙。
  return {
    addr,
    laddr_conflict_condition_t::all_at_object_content,
    laddr_conflict_policy_t::linear_search,
    block_size
  };
}

// 为对象节点保留局部对象号零，在给定分片、池和哈希范围内找位置。
laddr_hint_t laddr_hint_t::create_onode_hint(
  laddr_shard_t shard,
  laddr_pool_t pool,
  laddr_crush_hash_t crush,
  extent_len_t block_size)
{
  laddr_t addr = L_ADDR_MIN;
  // 只填入定位对象集合所需的三个字段。
  addr.set_shard(shard);
  addr.set_pool(pool);
  addr.set_reversed_hash(crush);
  // 随机化低位内容，不改变对象节点专用的零编号。
  addr.set_object_content(rand_field_aligned(block_size));

  CHECK_OBJECT_INFO(addr, shard, pool, crush);
  assert(addr.is_onode_extent_address());

  // 初始位置随机选择，后续冲突采用顺序搜索。
  return {
    addr,
    laddr_conflict_condition_t::all_at_object_content,
    laddr_conflict_policy_t::linear_search,
    block_size
  };
}

// 新对象需要独占对象前缀，即使仅有其他克隆的映射也算冲突。
laddr_hint_t laddr_hint_t::create_fresh_object_data_hint(
  laddr_shard_t shard,
  laddr_pool_t pool,
  laddr_crush_hash_t crush,
  extent_len_t block_size)
{
  // 从零偏移的数据区开始，冲突时只重选局部对象号。
  laddr_hint_t hint{
    L_ADDR_MIN,
    laddr_conflict_condition_t::object_prefix_at_object_id,
    laddr_conflict_policy_t::gen_random,
    block_size
  };
  // 先固定分布信息，再让随机选择避开保留对象号。
  hint.addr.set_shard(shard);
  hint.addr.set_pool(pool);
  hint.addr.set_reversed_hash(crush);
  // 此处仅产生候选，映射树负责确认唯一性。
  hint.find_next_random();

  CHECK_OBJECT_INFO(hint.addr, shard, pool, crush);
  assert(!hint.addr.is_metadata());
  assert(hint.addr.get_offset_bytes() == 0);
  return hint;
}

// 首次写入元数据时也要先为新对象选取独立前缀。
laddr_hint_t laddr_hint_t::create_fresh_object_md_hint(
  laddr_shard_t shard,
  laddr_pool_t pool,
  laddr_crush_hash_t crush,
  extent_len_t block_size)
{
  // 沿用首次写数据的对象号选择规则。
  auto hint = create_fresh_object_data_hint(shard, pool, crush, block_size);
  auto addr = hint.addr;

  // 切换到元数据区时保持克隆前缀和起始偏移。
  hint.addr.set_metadata(true);

  assert(hint.addr.get_clone_prefix() == addr.get_clone_prefix());
  assert(hint.addr.is_metadata());
  assert(hint.addr.get_offset_bytes() == 0);
  boost::ignore_unused(addr);
  return hint;
}

// 临时对象沿用指定对象号，初始克隆号取零。
laddr_hint_t laddr_hint_t::create_temp_object_data_hint(
  laddr_shard_t shard,
  laddr_pool_t pool,
  laddr_crush_hash_t crush,
  local_object_id_t id,
  extent_len_t block_size)
{
  // 若克隆前缀被占用，允许在同一对象下重选克隆号。
  laddr_hint_t hint{
    L_ADDR_MIN,
    laddr_conflict_condition_t::clone_prefix_at_clone_id,
    laddr_conflict_policy_t::gen_random,
    block_size
  };
  hint.addr.set_shard(shard);
  hint.addr.set_pool(pool);
  hint.addr.set_reversed_hash(crush);
  // 此处直接写入已有编号，不主动抽取新克隆号。
  hint.addr.set_local_object_id(id);

  CHECK_OBJECT_INFO(hint.addr, shard, pool, crush);
  assert(hint.addr.get_local_object_id() == id);
  assert(!hint.addr.is_metadata());
  assert(hint.addr.get_offset_bytes() == 0);
  return hint;
}

// 临时元数据从临时对象的数据候选派生。
laddr_hint_t laddr_hint_t::create_temp_object_md_hint(
  laddr_shard_t shard,
  laddr_pool_t pool,
  laddr_crush_hash_t crush,
  local_object_id_t id,
  extent_len_t block_size)
{
  // 复用给定对象号和初始克隆号。
  auto hint = create_temp_object_data_hint(
    shard, pool, crush, id, block_size);
  auto addr = hint.addr;

  // 仅改变内容类别，避免切到其他克隆。
  hint.addr.set_metadata(true);

  CHECK_OBJECT_INFO(hint.addr, shard, pool, crush);
  assert(hint.addr.get_clone_prefix() == addr.get_clone_prefix());
  assert(hint.addr.is_metadata());
  boost::ignore_unused(addr);
  return hint;
}


// 创建克隆时保留原对象身份，为整个克隆分配新前缀。
laddr_hint_t laddr_hint_t::create_clone_object_data_hint(
  laddr_shard_t shard,
  laddr_pool_t pool,
  laddr_crush_hash_t crush,
  local_object_id_t id,
  extent_len_t block_size)
{
  // 冲突粒度覆盖同一克隆下的全部数据和元数据。
  laddr_hint_t hint{
    L_ADDR_MIN,
    laddr_conflict_condition_t::clone_prefix_at_clone_id,
    laddr_conflict_policy_t::gen_random,
    block_size
  };
  hint.addr.set_shard(shard);
  hint.addr.set_pool(pool);
  hint.addr.set_reversed_hash(crush);
  // 先固定已有对象号，再从零以外选择克隆号。
  hint.addr.set_local_object_id(id);
  hint.find_next_random();

  CHECK_OBJECT_INFO(hint.addr, shard, pool, crush);
  assert(hint.addr.get_local_object_id() == id);
  assert(!hint.addr.is_metadata());
  assert(hint.addr.get_offset_bytes() == 0);
  return hint;
}

// 只含元数据的克隆也需要独立的克隆编号。
laddr_hint_t laddr_hint_t::create_clone_object_md_hint(
  laddr_shard_t shard,
  laddr_pool_t pool,
  laddr_crush_hash_t crush,
  local_object_id_t id,
  extent_len_t block_size)
{
  // 先按克隆数据路径生成编号，再选元数据区域。
  auto hint = create_clone_object_data_hint(shard, pool, crush, id, block_size);
  auto addr = hint.addr;

  // 标志位位于克隆前缀之后，不改变新选出的编号。
  hint.addr.set_metadata(true);

  CHECK_OBJECT_INFO(hint.addr, shard, pool, crush);
  assert(hint.addr.get_clone_prefix() == addr.get_clone_prefix());
  assert(hint.addr.is_metadata());
  boost::ignore_unused(addr);
  return hint;
}

// 已有克隆首次写数据时直接使用其数据区起点。
laddr_hint_t laddr_hint_t::create_object_data_hint(
  laddr_t clone_prefix,
  extent_len_t block_size)
{
  laddr_hint_t hint{
    clone_prefix,
    laddr_conflict_condition_t::all_at_never,
    laddr_conflict_policy_t::linear_search,
    block_size
  };

  // 调用者必须传入不带元数据标记和块偏移的前缀。
  assert(!hint.addr.is_metadata());
  assert(hint.addr.get_offset_blocks() == 0);
  return hint;
}

// 已有克隆可包含多个元数据区间，只重选块偏移。
laddr_hint_t laddr_hint_t::create_object_md_hint(
  laddr_t clone_prefix,
  extent_len_t block_size)
{
  laddr_hint_t hint{
    clone_prefix,
    laddr_conflict_condition_t::all_at_block_offset,
    laddr_conflict_policy_t::gen_random,
    block_size
  };

  // 先切入元数据区，随后随机选择对齐位置。
  hint.addr.set_metadata(true);
  hint.find_next_random();

  return hint;
}

// 按冲突粒度只替换允许变化的字段，不在此处访问映射树。
void laddr_hint_t::find_next_random() {
  assert(policy == laddr_conflict_policy_t::gen_random);

  // 只避开上一次候选，映射树仍须从新下界查找重叠区间和前缀冲突。
  auto orig_addr = addr;
  switch (condition) {
  // 对象号截断后可能回到旧值或落入保留区，两种情况都要重抽。
  case laddr_conflict_condition_t::object_prefix_at_object_id:
    do {
      addr.set_local_object_id(rand_field());
    } while (orig_addr == addr || !addr.is_object_address());
    // 分布信息和对象内容必须与重选前一致。
    assert(orig_addr.get_shard() == addr.get_shard());
    assert(orig_addr.get_pool() == addr.get_pool());
    assert(orig_addr.get_reversed_hash() == addr.get_reversed_hash());
    assert(orig_addr.get_object_content() == addr.get_object_content());
    assert(addr.is_object_address());
    break;
  // 克隆号变化即可退出，原对象、内容类别和块偏移均须保留。
  case laddr_conflict_condition_t::clone_prefix_at_clone_id:
    do {
      addr.set_local_clone_id(rand_field());
    } while (orig_addr.get_local_clone_id() == addr.get_local_clone_id());
    assert(orig_addr.get_object_prefix() == addr.get_object_prefix());
    assert(orig_addr.is_metadata() == addr.is_metadata());
    assert(orig_addr.get_offset_bytes() == addr.get_offset_bytes());
    assert(addr.is_object_address());
    break;
  // 全局或对象节点地址可替换整个内容字段，按设备块对齐后再判重。
  case laddr_conflict_condition_t::all_at_object_content:
    do {
      addr.set_object_content(rand_field_aligned(block_size));
    } while (orig_addr == addr);
    assert(orig_addr.get_object_prefix() == addr.get_object_prefix());
    assert(addr.is_global_address() || addr.is_onode_extent_address());
    break;
  // 在已选克隆和内容类别内抽取新块号，避免回到同一字节位置。
  case laddr_conflict_condition_t::all_at_block_offset:
    do {
      addr.set_offset_by_blocks(rand_field_aligned(block_size));
    } while (orig_addr.get_offset_bytes() == addr.get_offset_bytes());
    assert(orig_addr.get_object_info() == addr.get_object_info());
    assert(orig_addr.is_metadata() == addr.is_metadata());
    assert(orig_addr.get_local_clone_id() == addr.get_local_clone_id());
    assert((addr.get_offset_bytes() & get_block_size_mask(block_size)) == 0);
    break;
  // 固定地址没有可替换字段，进入随机重试说明调用约定被破坏。
  case laddr_conflict_condition_t::all_at_never:
    ceph_abort("impossible conflict case");
  default:
    __builtin_unreachable();
  }
}

std::ostream &operator<<(std::ostream &out, const pladdr_t &pladdr)
{
  out << "pladdr(";
  if (pladdr.is_laddr()) {
    // pladdr(local_clone_id=0x...)
    out << "local_clone_id=0x" << std::hex
	<< pladdr.get_local_clone_id() << std::dec;
  } else {
    // pladdr(paddr<...>)
    out << pladdr.get_paddr();
  }
  return out << ")";
}

std::ostream &operator<<(std::ostream &out, const paddr_t &rhs)
{
  auto id = rhs.get_device_id();
  out << "paddr<";
  if (rhs == P_ADDR_NULL) {
    out << "NULL";
  } else if (rhs == P_ADDR_MIN) {
    out << "MIN";
  } else if (rhs == P_ADDR_ZERO) {
    out << "ZERO";
  } else if (has_device_off(id)) {
    auto &s = rhs.as_res_paddr();
    out << device_id_printer_t{id}
        << ",0x"
        << std::hex << s.get_device_off() << std::dec;
  } else if (rhs.is_absolute_segmented()) {
    auto &s = rhs.as_seg_paddr();
    out << s.get_segment_id()
        << ",0x"
        << std::hex << s.get_segment_off() << std::dec;
  } else if (rhs.is_absolute_random_block()) {
    auto &s = rhs.as_blk_paddr();
    out << device_id_printer_t{s.get_device_id()}
        << ",0x"
        << std::hex << s.get_device_off() << std::dec;
  } else {
    out << "INVALID!";
  }
  return out << ">";
}

// 按日志滚动区间平移字节位置，结果供比较和裁剪边界计算使用。
journal_seq_t journal_seq_t::add_offset(
      backend_type_t type,
      device_off_t off,
      device_off_t roll_start,
      device_off_t roll_size) const
{
  // 输入必须能提取实际偏移，滚动长度必须为正。
  assert(offset.is_absolute());
  assert(off <= DEVICE_OFF_MAX && off >= DEVICE_OFF_MIN);
  assert(roll_start >= 0);
  assert(roll_size > 0);

  segment_seq_t jseq = segment_seq;
  device_off_t joff;
  // 分段日志从段首计数，环形日志用设备内字节位置，滚动区间跳过日志头块。
  if (type == backend_type_t::SEGMENTED) {
    joff = offset.as_seg_paddr().get_segment_off();
  } else {
    assert(type == backend_type_t::RANDOM_BLOCK);
    auto boff = offset.as_blk_paddr().get_device_off();
    joff = boff;
  }
  auto roll_end = roll_start + roll_size;
  // 允许输入恰在区间末端，向前计算时会归入下一轮。
  assert(joff >= roll_start);
  assert(joff <= roll_end);

  // 正向位移先折算完整轮数，再把余量加入本轮偏移。
  if (off >= 0) {
    device_off_t new_jseq = jseq + (off / roll_size);
    joff += (off % roll_size);
    // 到达右边界也算换轮，回绕后保留原来的起始保留区。
    if (joff >= roll_end) {
      ++new_jseq;
      joff -= roll_size;
    }
    // 最大序号留作空值，不能作为正常计算结果。
    assert(std::cmp_less(new_jseq, MAX_SEG_SEQ));
    jseq = static_cast<segment_seq_t>(new_jseq);
  } else {
    // 后退时先算整轮数，余量单独从当前位置扣除。
    device_off_t mod = (-off) / roll_size;
    joff -= ((-off) % roll_size);
    // 余量越过左边界需再借一轮，恢复到有效区间。
    if (joff < roll_start) {
      ++mod;
      joff += roll_size;
    }
    // 先判断可退轮数，防止无符号序号下溢。
    if (std::cmp_greater_equal(jseq, mod)) {
      jseq -= mod;
    } else {
      // 回退轮数超过当前序号时直接返回最小日志位置。
      return JOURNAL_SEQ_MIN;
    }
  }
  assert(joff >= roll_start);
  assert(joff < roll_end);
  // 只保留轮次和用于比较的偏移，不能据此直接发起设备读取。
  return journal_seq_t{jseq, make_block_relative_paddr(joff)};
}

// 计算当前位置相对另一绝对日志位置的有符号字节距离。
device_off_t journal_seq_t::relative_to(
      backend_type_t type,
      const journal_seq_t& r,
      device_off_t roll_start,
      device_off_t roll_size) const
{
  // 两端应来自同一日志布局，公共起始偏移在相减时抵消。
  assert(offset.is_absolute());
  assert(r.offset.is_absolute());
  assert(roll_start >= 0);
  assert(roll_size > 0);

  // 序号差先折算成完整滚动区间的字节数。
  device_off_t ret = static_cast<device_off_t>(segment_seq) - r.segment_seq;
  ret *= roll_size;
  // 分段后端只叠加段内偏移差，物理段号不表示日志顺序。
  if (type == backend_type_t::SEGMENTED) {
    ret += (static_cast<device_off_t>(offset.as_seg_paddr().get_segment_off()) -
            static_cast<device_off_t>(r.offset.as_seg_paddr().get_segment_off()));
  } else {
    assert(type == backend_type_t::RANDOM_BLOCK);
    // 环形日志在同一设备上取差，回绕次数已由序号差计入。
    ret += offset.as_blk_paddr().get_device_off() -
           r.offset.as_blk_paddr().get_device_off();
  }
  // 最终距离须可用设备偏移类型的有效位表示。
  assert(ret <= DEVICE_OFF_MAX && ret >= DEVICE_OFF_MIN);
  return ret;
}

std::ostream &operator<<(std::ostream &out, const journal_seq_t &seq)
{
  if (seq == JOURNAL_SEQ_NULL) {
    return out << "JOURNAL_SEQ_NULL";
  } else if (seq == JOURNAL_SEQ_MIN) {
    return out << "JOURNAL_SEQ_MIN";
  } else {
    return out << "jseq("
               << segment_seq_printer_t{seq.segment_seq}
               << ", " << seq.offset
               << ")";
  }
}

std::ostream &operator<<(std::ostream &out, extent_types_t t)
{
  switch (t) {
  case extent_types_t::ROOT:
    return out << "ROOT";
  case extent_types_t::LADDR_INTERNAL:
    return out << "LADDR_INTERNAL";
  case extent_types_t::LADDR_LEAF:
    return out << "LADDR_LEAF";
  case extent_types_t::DINK_LADDR_LEAF:
    return out << "LADDR_LEAF";
  case extent_types_t::ONODE_BLOCK_STAGED:
    return out << "ONODE_BLOCK_STAGED";
  case extent_types_t::ROOT_META:
    return out << "ROOT_META";
  case extent_types_t::OMAP_INNER:
    return out << "OMAP_INNER";
  case extent_types_t::OMAP_LEAF:
    return out << "OMAP_LEAF";
  case extent_types_t::COLL_BLOCK:
    return out << "COLL_BLOCK";
  case extent_types_t::OBJECT_DATA_BLOCK:
    return out << "OBJECT_DATA_BLOCK";
  case extent_types_t::ALLOC_INFO:
    return out << "ALLOC_INFO";
  case extent_types_t::JOURNAL_TAIL:
    return out << "JOURNAL_TAIL";
  case extent_types_t::TEST_BLOCK:
    return out << "TEST_BLOCK";
  case extent_types_t::TEST_BLOCK_PHYSICAL:
    return out << "TEST_BLOCK_PHYSICAL";
  case extent_types_t::BACKREF_INTERNAL:
    return out << "BACKREF_INTERNAL";
  case extent_types_t::BACKREF_LEAF:
    return out << "BACKREF_LEAF";
  case extent_types_t::LOG_NODE:
    return out << "LOG_NODE";
  case extent_types_t::NONE:
    return out << "NONE";
  default:
    return out << "UNKNOWN(" << (unsigned)t << ")";
  }
}

std::ostream &operator<<(std::ostream &out, rewrite_gen_printer_t gen)
{
  if (gen.gen == NULL_GENERATION) {
    return out << "GEN_NULL";
  } else if (gen.gen == INIT_GENERATION) {
    return out << "GEN_INIT";
  } else if (gen.gen == INLINE_GENERATION) {
    return out << "GEN_INL";
  } else if (gen.gen == OOL_GENERATION) {
    return out << "GEN_OOL";
  } else {
    return out << "GEN(" << (unsigned)gen.gen << ")";
  }
}

std::ostream &operator<<(std::ostream &out, data_category_t c)
{
  switch (c) {
    case data_category_t::METADATA:
      return out << "MD";
    case data_category_t::DATA:
      return out << "DATA";
    default:
      return out << "INVALID_CATEGORY!";
  }
}

// 分段写入器禁止原地重写，随机块写入器只对稳定的脏区间继续检查这里的类型条件。
bool can_inplace_rewrite(extent_types_t type) {
  return is_data_type(type);
}

std::ostream &operator<<(std::ostream &out, sea_time_point_printer_t tp)
{
  if (tp.tp == NULL_TIME) {
    return out << "tp(NULL)";
  }
  auto time = seastar::lowres_system_clock::to_time_t(tp.tp);
  char buf[32];
  std::strftime(buf, sizeof(buf), "%Y-%m-%d %H:%M:%S", std::localtime(&time));
  return out << "tp(" << buf << ")";
}

std::ostream &operator<<(std::ostream &out, mod_time_point_printer_t tp) {
  auto time = mod_to_timepoint(tp.tp);
  return out << "mod_" << sea_time_point_printer_t{time};
}

std::ostream &operator<<(std::ostream &out, const laddr_list_t &rhs)
{
  bool first = false;
  for (auto &i: rhs) {
    out << (first ? '[' : ',') << '(' << i.first << ',' << i.second << ')';
    first = true;
  }
  return out << ']';
}
std::ostream &operator<<(std::ostream &out, const paddr_list_t &rhs)
{
  bool first = false;
  for (auto &i: rhs) {
    out << (first ? '[' : ',') << '(' << i.first << ',' << i.second << ')';
    first = true;
  }
  return out << ']';
}

std::ostream &operator<<(std::ostream &out, const delta_info_t &delta)
{
  return out << "delta_info_t("
	     << "type: " << delta.type
	     << ", paddr: " << delta.paddr
	     << ", laddr: " << delta.laddr
	     << ", prev_crc: 0x" << std::hex << delta.prev_crc
	     << ", final_crc: 0x" << delta.final_crc
	     << ", length: 0x" << delta.length << std::dec
	     << ", pversion: " << delta.pversion
	     << ", ext_seq: " << segment_seq_printer_t{delta.ext_seq}
	     << ", seg_type: " << delta.seg_type
	     << ")";
}

std::ostream &operator<<(std::ostream &out, const journal_tail_delta_t &delta)
{
  return out << "journal_tail_delta_t("
             << "alloc_tail=" << delta.alloc_tail
             << ", dirty_tail=" << delta.dirty_tail
             << ")";
}

std::ostream &operator<<(std::ostream &out, const extent_info_t &info)
{
  return out << "extent_info_t("
	     << "type: " << info.type
	     << ", addr: " << info.addr
	     << ", len: 0x" << std::hex << info.len << std::dec
	     << ")";
}

std::ostream &operator<<(std::ostream &out, const segment_header_t &header)
{
  return out << "segment_header_t("
             << header.physical_segment_id
             << " " << header.type
             << " " << segment_seq_printer_t{header.segment_seq}
             << " " << header.category
             << " " << rewrite_gen_printer_t{header.generation}
             << ", dirty_tail=" << header.dirty_tail
             << ", alloc_tail=" << header.alloc_tail
             << ", segment_nonce=0x" << std::hex << header.segment_nonce << std::dec
	     << ", modify_time=" << mod_time_point_printer_t{header.modify_time}
             << ")";
}

std::ostream &operator<<(std::ostream &out, const segment_tail_t &tail)
{
  return out << "segment_tail_t("
             << tail.physical_segment_id
             << " " << tail.type
             << " " << segment_seq_printer_t{tail.segment_seq}
             << ", segment_nonce=0x" << std::hex << tail.segment_nonce << std::dec
             << ", modify_time=" << mod_time_point_printer_t{tail.modify_time}
             << ", num_extents=" << tail.num_extents
             << ")";
}

// 单条记录先计算未对齐的元数据长度，整组聚合后才填充。
extent_len_t record_size_t::get_raw_mdlength() const
{
  assert(record_type < record_type_t::MAX);
  // empty record is allowed to submit
  extent_len_t ret = plain_mdlength;
  // 日志记录即使没有区间和增量也需要记录头。
  if (record_type == record_type_t::JOURNAL) {
    ret += ceph::encoded_sizeof_bounded<record_header_t>();
  } else {
    // OOL won't contain metadata
    // 带外写只包含区间数据，不允许累计任何记录元数据。
    assert(ret == 0);
  }
  return ret;
}

// 加入完整区间时分开统计描述符和实际数据。
void record_size_t::account_extent(extent_len_t extent_len)
{
  assert(extent_len);
  // 只有日志需要为每个区间编码一份定长描述符。
  if (record_type == record_type_t::JOURNAL) {
    plain_mdlength += ceph::encoded_sizeof_bounded<extent_info_t>();
  } else {
    // OOL won't contain metadata
  }
  // 两类记录都要计入区间的实际字节数。
  dlength += extent_len;
}

// 增量属于日志元数据，按含变长载荷的编码大小计费。
void record_size_t::account(const delta_info_t& delta)
{
  assert(record_type == record_type_t::JOURNAL);
  assert(delta.bl.length());
  plain_mdlength += ceph::encoded_sizeof(delta);
}

std::ostream &operator<<(std::ostream &os, transaction_type_t type)
{
  switch (type) {
  case transaction_type_t::MUTATE:
    return os << "MUTATE";
  case transaction_type_t::READ:
    return os << "READ";
  case transaction_type_t::TRIM_DIRTY:
    return os << "TRIM_DIRTY";
  case transaction_type_t::TRIM_ALLOC:
    return os << "TRIM_ALLOC";
  case transaction_type_t::CLEANER_MAIN:
    return os << "CLEANER_MAIN";
  case transaction_type_t::CLEANER_COLD:
    return os << "CLEANER_COLD";
  case transaction_type_t::PROMOTE:
    return os << "PROMOTE";
  case transaction_type_t::DEMOTE:
    return os << "DEMOTE";
  case transaction_type_t::MAX:
    return os << "TRANS_TYPE_NULL";
  default:
    return os << "INVALID_TRANS_TYPE("
              << static_cast<std::size_t>(type)
              << ")";
  }
}

std::ostream &operator<<(std::ostream& out, const record_size_t& rsize)
{
  return out << "record_size_t("
             << "record_type=" << rsize.record_type
             << "raw_md=0x" << std::hex << rsize.get_raw_mdlength()
             << ", data=0x" << rsize.dlength << std::dec
             << ")";
}

std::ostream &operator<<(std::ostream& out, const record_type_t& type)
{
  switch (type) {
  case record_type_t::JOURNAL:
    return out << "JOURNAL";
  case record_type_t::OOL:
    return out << "OOL";
  case record_type_t::MAX:
    return out << "NULL";
  default:
    return out << "INVALID_RECORD_TYPE("
               << static_cast<std::size_t>(type)
               << ")";
  }
}

std::ostream &operator<<(std::ostream& out, const record_t& r)
{
  return out << "record_t("
             << "trans_type=" << r.trans_type
             << ", num_extents=" << r.extents.size()
             << ", num_deltas=" << r.deltas.size()
             << ", modify_time=" << sea_time_point_printer_t{r.modify_time}
             << ")";
}

std::ostream &operator<<(std::ostream& out, const record_header_t& r)
{
  return out << "record_header_t("
             << "type=" << r.type
             << ", num_extents=" << r.extents
             << ", num_deltas=" << r.deltas
             << ", modify_time=" << mod_time_point_printer_t{r.modify_time}
             << ")";
}

std::ostream& operator<<(std::ostream& out, const record_group_header_t& h)
{
  return out << "record_group_header_t("
             << "num_records=" << h.records
             << ", mdlength=0x" << std::hex << h.mdlength
             << ", dlength=0x" << h.dlength
             << ", segment_nonce=0x" << h.segment_nonce << std::dec
             << ", committed_to=" << h.committed_to
             << ", data_crc=0x" << std::hex << h.data_crc << std::dec
             << ")";
}

// 记录组只为整组追加一次组头和元数据校验字段。
extent_len_t record_group_size_t::get_raw_mdlength() const
{
  assert(record_type < record_type_t::MAX);
  extent_len_t ret = plain_mdlength;
  // 数据校验值已在组头中，额外空间只留给元数据校验值。
  if (record_type == record_type_t::JOURNAL) {
    ret += sizeof(checksum_t);
    ret += ceph::encoded_sizeof_bounded<record_group_header_t>();
  } else {
    // OOL won't contain metadata
    // 带外组无需预留头部或校验槽。
    assert(ret == 0);
  }
  return ret;
}

// 把一条记录并入同类型、同块大小的批次。
void record_group_size_t::account(
    const record_size_t& rsize,
    extent_len_t _block_size)
{
  // empty record is allowed to submit
  // 数据区直接拼接，每条记录的数据长度必须已经按设备块对齐。
  assert(_block_size > 0);
  assert(rsize.dlength % _block_size == 0);
  assert(block_size == 0 || block_size == _block_size);
  // 首条记录确定组的类型，此后禁止混合日志和带外写。
  assert(record_type == RECORD_TYPE_NULL ||
         record_type == rsize.record_type);
  block_size = _block_size;
  record_type = rsize.record_type;
  // 各记录只累加未填充长度，避免重复对齐。
  if (record_type == record_type_t::JOURNAL) {
    plain_mdlength += rsize.get_raw_mdlength();
  } else {
    // OOL won't contain metadata
    assert(rsize.get_raw_mdlength() == 0);
  }
  // 累计数据字节数也是后续记录在数据区中的起点。
  dlength += rsize.dlength;
}

std::ostream& operator<<(std::ostream& out, const record_group_size_t& size)
{
  return out << "record_group_size_t("
             << "record_type=" << size.record_type
             << "raw_md=0x" << std::hex << size.get_raw_mdlength()
             << ", data=0x" << size.dlength
             << ", block_size=0x" << size.block_size << std::dec
             << ", fullness=" << size.get_fullness()
             << ")";
}

std::ostream& operator<<(std::ostream& out, const record_group_t& rg)
{
  return out << "record_group_t("
             << "num_records=" << rg.records.size()
             << ", " << rg.size
             << ")";
}

// 单条提交也走记录组编码，保持扫描器只需识别一种布局。
ceph::bufferlist encode_record(
  record_t&& record,
  extent_len_t block_size,
  const journal_seq_t& committed_to,
  segment_nonce_t current_segment_nonce)
{
  // 移交记录所有权并按当前设备块大小计算组长度。
  record_group_t record_group(std::move(record), block_size);
  return encode_records(
      record_group,
      committed_to,
      current_segment_nonce);
}

// 将整组记录编码成待写缓冲区，返回前清空输入组。
ceph::bufferlist encode_records(
  record_group_t& record_group,
  const journal_seq_t& committed_to,
  segment_nonce_t current_segment_nonce)
{
  // 组中至少有一条记录，单条记录可不含数据。
  assert(record_group.size.record_type < record_type_t::MAX);
  assert(record_group.size.block_size > 0);
  assert(record_group.records.size() > 0);

  bufferlist data_bl;
  // 按记录顺序拼接区间，解码时按同一顺序累加长度还原各记录基址。
  for (auto& r: record_group.records) {
    // 每个区间贡献完整载荷，增量不会进入数据区。
    for (auto& i: r.extents) {
      assert(i.bl.length());
      data_bl.append(i.bl);
    }
  }

  // 带外写省去全部元数据，直接交出拼接后的数据。
  if (record_group.size.record_type == record_type_t::OOL) {
    // OOL won't contain metadata
    assert(record_group.size.get_mdlength() == 0);
    // 用预先记账的总长度核对实际载荷，随后释放组内条目。
    ceph_assert(data_bl.length() ==
                record_group.size.get_encoded_length());
    record_group.clear();
    return data_bl;
  }
  // JOURNAL
  bufferlist bl;
  // 组头带上后端标记和编码时已知的提交边界，本组写入结果要等设备返回。
  record_group_header_t header{
    static_cast<extent_len_t>(record_group.records.size()),
    record_group.size.get_mdlength(),
    record_group.size.dlength,
    current_segment_nonce,
    committed_to,
    // 数据校验覆盖全组区间载荷，与元数据校验分开计算。
    data_bl.crc32c(-1)
  };
  encode(header, bl);

  // 先在组头后留出校验槽，等元数据填充完再回写。
  auto metadata_crc_filler = bl.append_hole(sizeof(checksum_t));

  // 第一遍连续写完所有记录头，给后续两张变长列表提供条目数。
  for (auto& r: record_group.records) {
    record_header_t rheader{
      r.trans_type,
      (extent_len_t)r.deltas.size(),
      (extent_len_t)r.extents.size(),
      timepoint_to_mod(r.modify_time)
    };
    encode(rheader, bl);
  }
  // 第二遍按数据拼接顺序写区间描述，载荷本身已在数据缓冲区。
  for (auto& r: record_group.records) {
    for (const auto& i: r.extents) {
      encode(extent_info_t(i), bl);
    }
  }
  // 最后一遍逐条写入增量，解码时按各记录头的计数分组。
  for (auto& r: record_group.records) {
    for (const auto& i: r.deltas) {
      encode(i, bl);
    }
  }
  // 填充前核对实际编码长度，避免长度估算偏差被补零掩盖。
  ceph_assert(bl.length() == record_group.size.get_raw_mdlength());

  auto aligned_mdlength = record_group.size.get_mdlength();
  // 只在整组元数据末尾补零，使后续数据区从块边界开始。
  if (bl.length() != aligned_mdlength) {
    assert(bl.length() < aligned_mdlength);
    bl.append_zero(aligned_mdlength - bl.length());
  }

  auto bliter = bl.cbegin();
  // 先计算组头校验，再跳过校验槽继续累计。
  auto metadata_crc = bliter.crc32c(
    ceph::encoded_sizeof_bounded<record_group_header_t>(),
    -1);
  bliter += sizeof(checksum_t); /* metadata crc hole */
  // 其余元数据连同对齐填充都参与校验。
  metadata_crc = bliter.crc32c(
    bliter.get_remaining(),
    metadata_crc);
  ceph_le32 metadata_crc_le;
  metadata_crc_le = metadata_crc;
  // 按小端写回预留位置，保持后续字段偏移不变。
  metadata_crc_filler.copy_in(
    sizeof(checksum_t),
    reinterpret_cast<const char *>(&metadata_crc_le));

  // 把数据接到已对齐的元数据之后，再核对整组长度。
  bl.claim_append(data_bl);
  ceph_assert(bl.length() == record_group.size.get_encoded_length());

  // 返回的缓冲区持有待写内容，合批请求仍要等 RecordBatch::set_result 通知写入结果。
  record_group.clear();
  return bl;
}

// 先试读组头并比对后端标记，扫描器还要检查长度并校验完整元数据。
std::optional<record_group_header_t>
try_decode_records_header(
    const ceph::bufferlist& header_bl,
    segment_nonce_t expected_nonce)
{
  auto bp = header_bl.cbegin();
  record_group_header_t header;
  try {
    decode(header, bp);
  } catch (ceph::buffer::error &e) {
    journal_logger().debug(
        "try_decode_records_header: failed, "
        "cannot decode record_group_header_t, got {}.",
        e.what());
    // 解码失败让扫描器停止寻找新组，已解出组头但长度越界则由扫描器报输入输出错误。
    return std::nullopt;
  }
  // 环形日志各轮共用同一标记，匹配后仍要用提交位置辨别回绕轮次。
  if (header.segment_nonce != expected_nonce) {
    journal_logger().debug(
        "try_decode_records_header: failed, record_group_header nonce mismatch, "
        "read {}, expected {}!",
        header.segment_nonce,
        expected_nonce);
    return std::nullopt;
  }
  return header;
}

// 对完整元数据缓冲区复算校验，范围与写入端一致。
bool validate_records_metadata(
    const ceph::bufferlist& md_bl)
{
  auto bliter = md_bl.cbegin();
  auto test_crc = bliter.crc32c(
    ceph::encoded_sizeof_bounded<record_group_header_t>(),
    -1);
  ceph_le32 recorded_crc_le;
  // 读取小端校验值同时把迭代器移过校验槽。
  decode(recorded_crc_le, bliter);
  uint32_t recorded_crc = recorded_crc_le;
  // 从记录头开始续算至填充末尾，不包含校验值自身。
  test_crc = bliter.crc32c(
    bliter.get_remaining(),
    test_crc);
  bool success = (test_crc == recorded_crc);
  if (!success) {
    journal_logger().debug(
        "validate_records_metadata: failed, metadata crc mismatch.");
  }
  // 由扫描器根据匹配结果决定是否继续接收组头。
  return success;
}

// 对缺少后续提交证明的记录组，可单独核验数据区。
bool validate_records_data(
    const record_group_header_t& header,
    const ceph::bufferlist& data_bl)
{
  // 对照组头中的数据校验值，失败时不能消费该组。
  bool success = (data_bl.crc32c(-1) == header.data_crc);
  if (!success) {
    journal_logger().debug(
        "validate_records_data: failed, data crc mismatch!");
  }
  return success;
}

// 从连续的记录头区域恢复每条记录的区间数和增量数。
std::optional<std::vector<record_header_t>>
try_decode_record_headers(
    const record_group_header_t& header,
    const ceph::bufferlist& md_bl)
{
  auto bliter = md_bl.cbegin();
  // 跳过组头及其后的元数据校验槽。
  bliter += ceph::encoded_sizeof_bounded<record_group_header_t>();
  bliter += sizeof(checksum_t); /* metadata crc hole */
  std::vector<record_header_t> record_headers(header.records);
  // 每轮解出一条记录头，顺序必须和编码时一致。
  for (auto &&i: record_headers) {
    try {
      decode(i, bliter);
    } catch (ceph::buffer::error &e) {
      journal_logger().debug(
          "try_decode_record_headers: failed, "
          "cannot decode record_header_t, got {}.",
          e.what());
      // 任一头部损坏都会使后续列表边界不可信，整组返回空值。
      return std::nullopt;
    }
  }
  return record_headers;
}

// 按记录拆分区间描述，保留记录头供增量解码使用。
std::optional<std::vector<record_extent_infos_t> >
try_decode_extent_infos(
    const record_group_header_t& header,
    const ceph::bufferlist& md_bl)
{
  // 没有完整的记录头数组就无法确定各条记录的区间数。
  auto maybe_headers = try_decode_record_headers(header, md_bl);
  if (!maybe_headers) {
    return std::nullopt;
  }

  auto bliter = md_bl.cbegin();
  // 跨过组头、校验槽和所有记录头，定位首个区间描述符。
  bliter += ceph::encoded_sizeof_bounded<record_group_header_t>();
  bliter += sizeof(checksum_t); /* metadata crc hole */
  bliter += (ceph::encoded_sizeof_bounded<record_header_t>() *
             maybe_headers->size());

  std::vector<record_extent_infos_t> record_extent_infos(
      maybe_headers->size());
  auto result_iter = record_extent_infos.begin();
  // 每条记录占一个结果槽，即使其区间数为零也要保留。
  for (auto& h: *maybe_headers) {
    result_iter->header = h;
    result_iter->extent_infos.resize(h.extents);
    // 迭代器连续前移，按当前头部声明的数量读取描述符。
    for (auto& i: result_iter->extent_infos) {
      try {
        decode(i, bliter);
      } catch (ceph::buffer::error &e) {
        journal_logger().debug(
            "try_decode_extent_infos: failed, "
            "cannot decode extent_info_t, got {}.",
            e.what());
        // 解码失败时丢弃部分结果，避免用错误长度推算数据位置。
        return std::nullopt;
      }
    }
    ++result_iter;
  }
  return record_extent_infos;
}

// 还原各记录的增量、修改时间和解析相对地址所需的数据基址。
std::optional<std::vector<record_deltas_t> >
try_decode_deltas(
    const record_group_header_t& header,
    const ceph::bufferlist& md_bl,
    paddr_t record_block_base)
{
  // 先取齐区间长度，缺失时无法重建后续记录基址。
  auto maybe_record_extent_infos = try_decode_extent_infos(header, md_bl);
  if (!maybe_record_extent_infos) {
    return std::nullopt;
  }

  auto bliter = md_bl.cbegin();
  // 跳过固定头部区域，再累计所有记录的描述符大小。
  bliter += ceph::encoded_sizeof_bounded<record_group_header_t>();
  bliter += sizeof(checksum_t); /* metadata crc hole */
  bliter += (ceph::encoded_sizeof_bounded<record_header_t>() *
             maybe_record_extent_infos->size());
  // 增量集中在整组描述符之后，零区间记录不占描述符空间。
  for (auto& r: *maybe_record_extent_infos) {
    bliter += (ceph::encoded_sizeof_bounded<extent_info_t>() *
               r.extent_infos.size());
  }

  std::vector<record_deltas_t> record_deltas(
      maybe_record_extent_infos->size());
  auto result_iter = record_deltas.begin();
  // 每轮先保存当前记录的数据起点，再处理其增量。
  for (auto& r: *maybe_record_extent_infos) {
    result_iter->record_block_base = record_block_base;
    result_iter->deltas.resize(r.header.deltas);
    // 根据记录头的增量数逐个解码，所有增量共享该记录的修改时间。
    for (auto& i: result_iter->deltas) {
      try {
        decode(i.second, bliter);
        i.first = mod_to_timepoint(r.header.modify_time);
      } catch (ceph::buffer::error &e) {
        journal_logger().debug(
            "try_decode_deltas: failed, "
            "cannot decode delta_info_t, got {}.",
            e.what());
        // 不返回半组结果，两种日志的 replay_segment 都将解码失败转成输入输出错误。
        return std::nullopt;
      }
    }
    // 只有完整区间占用数据区，下一条基址只加这些区间的字节长度。
    for (auto& i: r.extent_infos) {
      record_block_base = record_block_base.add_offset(i.len);
    }
    ++result_iter;
  }
  return record_deltas;
}

std::ostream& operator<<(std::ostream& out, placement_hint_t h)
{
  switch (h) {
  case placement_hint_t::HOT:
    return out << "Hint(HOT)";
  case placement_hint_t::COLD:
    return out << "Hint(COLD)";
  case placement_hint_t::REWRITE:
    return out << "Hint(REWRITE)";
  case PLACEMENT_HINT_NULL:
    return out << "Hint(NULL)";
  default:
    return out << "INVALID_PLACEMENT_HINT_TYPE!";
  }
}

std::ostream& operator<<(std::ostream& out, write_policy_t w)
{
  switch(w) {
  case write_policy_t::WRITE_BACK:
    return out << "WRITE_BACK";
  case write_policy_t::WRITE_THROUGH:
    return out << "WRITE_THROUGH";
  }
  std::unreachable();
}

// 当前设备类型均允许推迟分配，实际分配时机由写入路径选择。
bool can_delay_allocation(device_type_t type) {
  // Some types of device may not support delayed allocation, for example PMEM.
  // All types of device currently support delayed allocation.
  return true;
}

// 介质名称按大写字面值匹配，未识别时保留未指定状态。
device_type_t string_to_device_type(std::string type) {
  if (type == "HDD") {
    return device_type_t::HDD;
  }
  if (type == "SSD") {
    return device_type_t::SSD;
  }
  if (type == "ZBD") {
    return device_type_t::ZBD;
  }
  return device_type_t::NONE;
}

std::ostream& operator<<(std::ostream& out, device_type_t t)
{
  switch (t) {
  case device_type_t::NONE:
    return out << "NONE";
  case device_type_t::HDD:
    return out << "HDD";
  case device_type_t::SSD:
    return out << "SSD";
  case device_type_t::ZBD:
    return out << "ZBD";
  case device_type_t::EPHEMERAL_COLD:
    return out << "EPHEMERAL_COLD";
  case device_type_t::EPHEMERAL_MAIN:
    return out << "EPHEMERAL_MAIN";
  default:
    return out << "INVALID_DEVICE_TYPE!";
  }
}

// 缓存和数据设备分别解析后端配置，有缓存设备时由其后端决定日志布局。
backend_type_t string_to_backend_type(const std::string &str) {
  if (str == "SEGMENTED") {
    return backend_type_t::SEGMENTED;
  } else if (str == "RANDOM_BLOCK") {
    return backend_type_t::RANDOM_BLOCK;
  } else {
    // 无效后端配置直接终止，后面的返回语句不提供运行时回退。
    ceph_abort("backend str not valid");
    return backend_type_t::SEGMENTED;
  }
}

std::ostream& operator<<(std::ostream& out, backend_type_t btype) {
  switch (btype) {
  case backend_type_t::NONE:
    return out << "NONE";
  case backend_type_t::SEGMENTED:
    return out << "SEGMENTED";
  case backend_type_t::RANDOM_BLOCK:
    return out << "RANDOM_BLOCK";
  }
  return out << "INVALID_BACKEND_TYPE(" << static_cast<int>(btype) << ")";
}

std::ostream& operator<<(std::ostream& out, const write_result_t& w)
{
  return out << "write_result_t("
             << "start=" << w.start_seq
             << ", length=0x" << std::hex << w.length << std::dec
             << ")";
}

std::ostream& operator<<(std::ostream& out, const record_locator_t& l)
{
  return out << "record_locator_t("
             << "block_base=" << l.record_block_base
             << ", " << l.write_result
             << ")";
}

// 扫描器验证元数据后暂存该组，等待提交位置或数据校验确认。
void scan_valid_records_cursor::emplace_record_group(
    const record_group_header_t& header, ceph::bufferlist&& md_bl)
{
  auto new_committed_to = header.committed_to;
  // 仅在旧边界非空时比较日志次序，空哨兵排在所有有效位置之后。
  ceph_assert(last_committed == JOURNAL_SEQ_NULL ||
              last_committed <= new_committed_to);
  last_committed = new_committed_to;
  // 先保存组首供异步处理器定位数据，推进读取位置不代表已消费该组。
  pending_record_groups.emplace_back(
    seq.offset,
    header,
    std::move(md_bl));
  // 跳过对齐元数据和全部数据，下一次读取从下一组头开始。
  increment_seq(header.dlength + header.mdlength);
  // 非空提交位置必须早于推进后的扫描位置。
  ceph_assert(new_committed_to == JOURNAL_SEQ_NULL ||
              new_committed_to < seq);
}

std::ostream& operator<<(std::ostream& out, const scan_valid_records_cursor& c)
{
  return out << "cursor(last_valid_header_found=" << c.last_valid_header_found
             << ", seq=" << c.seq
             << ", last_committed=" << c.last_committed
             << ", pending_record_groups=" << c.pending_record_groups.size()
             << ", num_consumed_records=" << c.num_consumed_records
             << ")";
}

std::ostream& operator<<(std::ostream& out, const tw_stats_printer_t& p)
{
  constexpr const char* dfmt = "{:.2f}";
  double d_num_records = static_cast<double>(p.stats.num_records);
  out << "rps="
      << fmt::format(dfmt, d_num_records/p.seconds)
      << ",bwMiB="
      << fmt::format(dfmt, p.stats.get_total_bytes()/p.seconds/(1<<20))
      << ",sizeB="
      << fmt::format(dfmt, p.stats.get_total_bytes()/d_num_records)
      << "("
      << fmt::format(dfmt, p.stats.data_bytes/d_num_records)
      << ","
      << fmt::format(dfmt, p.stats.metadata_bytes/d_num_records)
      << ")";
  return out;
}

std::ostream& operator<<(std::ostream& out, const writer_stats_printer_t& p)
{
  constexpr const char* dfmt = "{:.2f}";
  auto d_num_io = static_cast<double>(p.stats.io_depth_stats.num_io);
  out << "iops="
      << fmt::format(dfmt, d_num_io/p.seconds)
      << ",depth="
      << fmt::format(dfmt, p.stats.io_depth_stats.average())
      << ",batch="
      << fmt::format(dfmt, p.stats.record_batch_stats.average())
      << ",bwMiB="
      << fmt::format(dfmt, p.stats.get_total_bytes()/p.seconds/(1<<20))
      << ",sizeB="
      << fmt::format(dfmt, p.stats.get_total_bytes()/d_num_io)
      << "("
      << fmt::format(dfmt, p.stats.data_bytes/d_num_io)
      << ","
      << fmt::format(dfmt, p.stats.record_group_metadata_bytes/d_num_io)
      << ","
      << fmt::format(dfmt, p.stats.record_group_padding_bytes/d_num_io)
      << ")";
  return out;
}

std::ostream& operator<<(std::ostream& out, const cache_size_stats_t& p)
{
  constexpr const char* dfmt = "{:.2f}";
  out << "("
      << fmt::format(dfmt, p.get_mb())
      << "MiB,"
      << fmt::format(dfmt, p.get_avg_kb())
      << "KiB,"
      << p.num_extents
      << ")";
  return out;
}

std::ostream& operator<<(std::ostream& out, const cache_size_stats_printer_t& p)
{
  constexpr const char* dfmt = "{:.2f}";
  out << "("
      << fmt::format(dfmt, p.stats.get_mb()/p.seconds)
      << "MiB/s,"
      << fmt::format(dfmt, p.stats.get_avg_kb())
      << "KiB,"
      << fmt::format(dfmt, p.stats.num_extents/p.seconds)
      << "ps)";
  return out;
}

std::ostream& operator<<(std::ostream& out, const cache_io_stats_printer_t& p)
{
  out << "in"
      << cache_size_stats_printer_t{p.seconds, p.stats.in_sizes}
      << " out"
      << cache_size_stats_printer_t{p.seconds, p.stats.out_sizes};
  return out;
}

std::ostream& operator<<(std::ostream& out, const dirty_io_stats_printer_t& p)
{
  constexpr const char* dfmt = "{:.2f}";
  out << "in"
      << cache_size_stats_printer_t{p.seconds, p.stats.in_sizes}
      << " replaces="
      << fmt::format(dfmt, p.stats.num_replace/p.seconds)
      << "ps out"
      << cache_size_stats_printer_t{p.seconds, p.stats.out_sizes}
      << " outv="
      << fmt::format(dfmt, p.stats.get_avg_out_version());
  return out;
}

std::ostream& operator<<(std::ostream& out, const cache_access_stats_printer_t& p)
{
  constexpr const char* dfmt = "{:.2f}";
  double total_access = static_cast<double>(p.stats.get_total_access());
  out << "(";
  if (total_access > 1000000) {
    out << fmt::format(dfmt, total_access/1000000)
        << "M, ";
  } else {
    out << fmt::format(dfmt, total_access/1000)
        << "K, ";
  }
  double trans_hit = static_cast<double>(p.stats.get_trans_hit());
  double cache_hit = static_cast<double>(p.stats.get_cache_hit());
  double cache_access = static_cast<double>(p.stats.get_cache_access());
  double load_absent = static_cast<double>(p.stats.load_absent);
  out << "trans-hit="
      << fmt::format(dfmt, trans_hit/total_access*100)
      << "%(pend"
      << fmt::format(dfmt, p.stats.trans_pending/trans_hit)
      << ",dirt"
      << fmt::format(dfmt, p.stats.trans_dirty/trans_hit)
      << ",lru"
      << fmt::format(dfmt, p.stats.trans_lru/trans_hit)
      << "), cache-hit="
      << fmt::format(dfmt, cache_hit/cache_access*100)
      << "%(dirt"
      << fmt::format(dfmt, p.stats.cache_dirty/cache_hit)
      << ",lru"
      << fmt::format(dfmt, p.stats.cache_lru/cache_hit)
      <<"), load-present/absent="
      << fmt::format(dfmt, p.stats.load_present/load_absent)
      << ")";
  return out;
}

std::ostream& operator<<(std::ostream& out, const omap_type_t& t)
{
  switch(t) {
  case omap_type_t::XATTR:
    return out << "XATTR";
  case omap_type_t::OMAP:
    return out << "OMAP";
  case omap_type_t::LOG:
    return out << "LOG";
  default:
    return out << "INVALID_OMAP_TYPE!";
  }
}

// 按调用方提供的编号基值解析设备目录项，不合格的名字由遍历方跳过。
std::optional<device_id_t> parse_device_id(
  const seastar::sstring &name,
  device_id_t base)
{
  // 主设备不带数字后缀，直接占用基值。
  if (name == "block") {
    return base;
  }
  constexpr std::string_view prefix = "block.";
  // 次设备名必须含固定前缀和非空后缀。
  if (!name.starts_with(prefix) || name.size() <= prefix.size()) {
    return std::nullopt;
  }
  // Only accept block.<numeric-id>. Names like block.db / block.wal are
  // concrete device entries, not SeaStore secondary device directories.
  std::string_view id_str(name.data() + prefix.size(),
                          name.size() - prefix.size());
  unsigned int id = 0;
  auto [ptr, ec] = std::from_chars(id_str.data(),
                                   id_str.data() + id_str.size(), id);
  // Reject non-digits, parse failures, or trailing garbage (e.g. block.1a).
  // 整段后缀都必须可解析，不能仅接受开头的一串数字。
  if (ec != std::errc() || ptr != id_str.data() + id_str.size()) {
    return std::nullopt;
  }
  // 零会与主设备重号，最大值留作空设备编号。
  if (id == 0 || id >= std::numeric_limits<device_id_t>::max()) {
    return std::nullopt;
  }
  // 先用宽整数叠加缓存设备占用的编号，再检查能否缩窄。
  const unsigned sum = static_cast<unsigned>(base) + id;
  // 此处只排除达到空编号的结果，地址类别另由设备布局决定。
  if (sum >= std::numeric_limits<device_id_t>::max()) {
    return std::nullopt;
  }
  return std::make_optional<device_id_t>(static_cast<device_id_t>(sum));
}

} // namespace crimson::os::seastore
