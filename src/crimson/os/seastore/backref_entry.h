// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <memory>
#include <iostream>
#include <map>
#include <set>
#include <vector>

#if FMT_VERSION >= 90000
#include <fmt/ostream.h>
#endif

#include <boost/intrusive/set.hpp>

#include "crimson/os/seastore/seastore_types.h"

namespace crimson::os::seastore {

// 缓存一笔物理区间的反向映射变化，纯随机块后端未强制维护反向树时可跳过此缓存。
struct backref_entry_t {
  // 每条变化只有一个所有者，物理地址索引通过内嵌挂钩借用它。
  using ref_t = std::unique_ptr<backref_entry_t>;

  // 从事务或日志中的地址、字节长度和区类型构造同一种记录。
  backref_entry_t(
    const paddr_t& paddr,
    const laddr_t& laddr,
    extent_len_t len,
    extent_types_t type)
    : paddr(paddr),
      laddr(laddr),
      len(len),
      type(type) {
    // 空区间无法对应一次分配或退役。
    assert(len > 0);
  }
  // 物理起点同时是范围扫描和删除旧映射的查找键。
  paddr_t paddr = P_ADDR_NULL;
  // 分配记录携带逻辑起点，空逻辑地址专门标识退役。
  laddr_t laddr = L_ADDR_NULL;
  // 保留原区间字节数，清理器删除候选时会核对长度。
  extent_len_t len = 0;
  // 存活核验需要据此区分逻辑区和树节点等类型。
  extent_types_t type = extent_types_t::NONE;
  // 按物理起点排列，同址变化在多重集合中可并存。
  friend bool operator< (
    const backref_entry_t &l,
    const backref_entry_t &r) {
    return l.paddr < r.paddr;
  }
  // 逆序比较沿用相同的地址键。
  friend bool operator> (
    const backref_entry_t &l,
    const backref_entry_t &r) {
    return l.paddr > r.paddr;
  }
  // 相等只表示物理起点相同，无法判断两次变化的内容是否一致。
  friend bool operator== (
    const backref_entry_t &l,
    const backref_entry_t &r) {
    return l.paddr == r.paddr;
  }

  // 自动脱链让按日志序号销毁记录时同步撤下物理索引项。
  using set_hook_t =
    boost::intrusive::set_member_hook<
      boost::intrusive::link_mode<
	boost::intrusive::auto_unlink>>;
  // 每条记录借此挂入一个物理地址索引。
  set_hook_t backref_set_hook;
  // 指定侵入式容器从记录的哪个成员取得挂钩。
  using backref_set_member_options = boost::intrusive::member_hook<
    backref_entry_t,
    set_hook_t,
    &backref_entry_t::backref_set_hook>;
  // 同址的分配和退役可同时待合并，自动脱链要求关闭常数时间计数。
  using multiset_t = boost::intrusive::multiset<
    backref_entry_t,
    backref_set_member_options,
    boost::intrusive::constant_time_size<false>>;

  // 清理器可直接拿物理地址查候选，无需构造带长度的临时记录。
  struct cmp_t {
    // 启用集合按异构键查找的重载。
    using is_transparent = paddr_t;
    // 两条候选按物理起点去重。
    bool operator()(
      const backref_entry_t &l,
      const backref_entry_t &r) const {
      return l.paddr < r.paddr;
    }
    // 判断查询地址是否排在候选之前。
    bool operator()(const paddr_t l, const backref_entry_t &r) const {
      return l < r.paddr;
    }
    // 判断候选是否排在查询地址之前。
    bool operator()(const backref_entry_t &l, const paddr_t r) const {
      return l.paddr < r;
    }
  };

  // 为需要反向索引的新分配保留可供存活核验的映射。
  static ref_t create_alloc(
      const paddr_t& paddr,
      const laddr_t& laddr,
      extent_len_t len,
      extent_types_t type) {
    // 只有纳入反向树管理的类型才走这条路径。
    assert(is_backref_mapped_type(type));
    // 禁止分配使用退役标记，避免合入时误删映射。
    assert(laddr != L_ADDR_NULL);
    return std::make_unique<backref_entry_t>(
      paddr, laddr, len, type);
  }

  // 记录待移除的物理区间，实际删树由合并事务完成。
  static ref_t create_retire(
      const paddr_t& paddr,
      extent_len_t len,
      extent_types_t type) {
    // 退役与分配必须遵循相同的类型范围。
    assert(is_backref_mapped_type(type));
    // 空逻辑地址让合并器选择按物理键删除。
    return std::make_unique<backref_entry_t>(
      paddr, L_ADDR_NULL, len, type);
  }

  // 重放方先将记录相对地址转成绝对地址，再沿用日志里的逻辑地址标记恢复分配或退役。
  static ref_t create(const alloc_blk_t& delta) {
    return std::make_unique<backref_entry_t>(
      delta.paddr, delta.laddr, delta.len, delta.type);
  }
};

inline std::ostream &operator<<(std::ostream &out, const backref_entry_t &ent) {
  return out << "backref_entry_t{"
	     << ent.paddr << "~0x" << std::hex << ent.len << std::dec << ", "
	     << "laddr: " << ent.laddr << ", "
	     << "type: " << ent.type
	     << "}";
}

// 转交单条记录时一并移交其所有权。
using backref_entry_ref = backref_entry_t::ref_t;
// 缓存按物理地址扫描尚未裁剪的变化。
using backref_entry_mset_t = backref_entry_t::multiset_t;
// 同一批内保留各项变化的处理顺序。
using backref_entry_refs_t = std::vector<backref_entry_ref>;
// 提交完成后按日志起始序号持有批次，裁剪时连同指定序号的记录一起释放。
using backref_entryrefs_by_seq_t = std::map<journal_seq_t, backref_entry_refs_t>;
// 段清理器在此集合上叠加缓存变化，每个物理起点只留一个候选。
using backref_entry_query_set_t = std::set<backref_entry_t, backref_entry_t::cmp_t>;

} // namespace crimson::os::seastore

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::os::seastore::backref_entry_t> : fmt::ostream_formatter {};
#endif
