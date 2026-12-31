// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <iostream>
#include <unordered_map>

#include <boost/intrusive/list.hpp>
#include <boost/intrusive/set.hpp>
#include <boost/intrusive/unordered_set.hpp>
#include <boost/intrusive_ptr.hpp>
#include <boost/smart_ptr/intrusive_ref_counter.hpp>

#include "seastar/core/shared_future.hh"

#include "include/buffer.h"
#include "crimson/os/seastore/seastore_types.h"
#include "crimson/os/seastore/seastore_dma_alloc.h"
#include "crimson/common/errorator.h"

struct btree_lba_manager_test;
struct lba_btree_test;
struct btree_test_base;
struct cache_test_t;

namespace crimson::os::seastore {

class Transaction;
class CachedExtent;
// 区间对象内嵌引用计数，索引摘链后仍可由事务或异步读持有。
using CachedExtentRef = boost::intrusive_ptr<CachedExtent>;
class SegmentedAllocator;
class TransactionManager;
class ExtentPlacementManager;

// #define DEBUG_CACHED_EXTENT_REF
#ifdef DEBUG_CACHED_EXTENT_REF

void intrusive_ptr_add_ref(CachedExtent *);
void intrusive_ptr_release(CachedExtent *);

#endif

// Note: BufferSpace::to_full_ptr() also creates extent ptr.

// 为即将被覆盖的字节申请缓冲，调用方不能假定初值为零。
inline ceph::bufferptr create_extent_ptr_rand(extent_len_t len) {
  // 非空长度必须是整页字节数，以满足底层读写对齐要求。
  assert(is_aligned(len, CEPH_PAGE_SIZE));
  assert(len > 0);
  // 由分配器选择适用的 DMA 缓冲或页对齐内存。
  return ceph::bufferptr(alloc_dma_or_page_aligned(len));
}

// 需要零填充的区间沿用同一分配约束。
inline ceph::bufferptr create_extent_ptr_zero(extent_len_t len) {
  auto bp = create_extent_ptr_rand(len);
  // 在交给调用者之前清零全部字节。
  bp.zero();
  return bp;
}

// 保留派生类型的同时沿用区间的侵入式引用计数。
template <typename T>
using TCachedExtentRef = boost::intrusive_ptr<T>;

/**
 * CachedExtent
 */
namespace onode {
  class DummyNodeExtent;
  class TestReplayExtent;
}


// 修改副本和退休记录共用按事务编号检索的视图节点。
struct trans_spec_view_t {
  // if the extent is pending, this points to the transaction
  // 仅借用事务，脱离事务的实例以空指针表示无归属。
  Transaction *t = nullptr;
  // 未绑定事务时也可先构造区间，稍后由初始化路径设置归属。
  trans_spec_view_t() = default;
  // 退休记录构造时立即关联发起退休的事务。
  trans_spec_view_t(Transaction &t);
  // 析构成员钩子时自动撤销仍存在的集合链接。
  virtual ~trans_spec_view_t() = default;

  // 集合插入和按裸事务编号查找必须使用同一顺序。
  struct cmp_t {
    // 两个挂链节点按事务编号比较。
    bool operator()(
      const trans_spec_view_t &lhs,
      const trans_spec_view_t &rhs) const;
    // 支持查找键位于左侧的比较。
    bool operator()(
      const transaction_id_t &lhs,
      const trans_spec_view_t &rhs) const;
    // 反向比较用于确认查找键是否与节点等价。
    bool operator()(
      const trans_spec_view_t &lhs,
      const transaction_id_t &rhs) const;
  };

  // 自动摘链使事务释放记录时无需再遍历区间的视图集合。
  using trans_view_hook_t =
    boost::intrusive::set_member_hook<
      boost::intrusive::link_mode<
        boost::intrusive::auto_unlink>>;
  // 一个节点同一时刻只能挂入一个事务视图集合。
  trans_view_hook_t trans_view_hook;

  // 指定集合直接使用节点内的钩子，无需另分配树节点。
  using trans_view_member_options =
    boost::intrusive::member_hook<
      trans_spec_view_t,
      trans_view_hook_t,
      &trans_spec_view_t::trans_view_hook>;
  // 集合不拥有节点，允许成员自行摘链，因此不维护常数时间的大小计数。
  using trans_view_set_t = boost::intrusive::set<
    trans_spec_view_t,
    trans_view_member_options,
    boost::intrusive::constant_time_size<false>,
    boost::intrusive::compare<cmp_t>>;
};

// 单个待读空洞同时描述设备偏移和读入目标。
struct load_range_t {
  // 相对区间起点的字节偏移，提交读时再加物理基址。
  extent_len_t offset;
  // 持有缓存中同一段存储，确保异步读期间目标有效。
  ceph::bufferptr ptr;

  // 读入字节数由切片长度确定。
  extent_len_t get_length() const {
    return ptr.length();
  }

  // 返回半开区间右端，供下一个空洞检查顺序。
  extent_len_t get_end() const {
    extent_len_t end = offset + ptr.length();
    // 空洞必须非空且终点计算不能回绕。
    assert(end > offset);
    return end;
  }
};
// 一次局部读取可能跨过多个已缓存段，只收集其间缺失的部分。
struct load_ranges_t {
  // 累加新分配的字节数，命中部分不重复计费。
  extent_len_t length = 0;
  // 按偏移从小到大保存读目标，供缓存并行提交。
  std::list<load_range_t> ranges;

  // 把一个新空洞连同其缓冲引用交给本次读请求。
  void push_back(extent_len_t offset, ceph::bufferptr ptr) {
    // 两个空洞之间应有已缓存字节，相邻空洞应合为一次读。
    assert(ranges.empty() ||
           (ranges.back().get_end() < offset));
    assert(ptr.length());
    // 累计长度后再移交缓冲，避免读取已移动的对象。
    length += ptr.length();
    ranges.push_back({offset, std::move(ptr)});
  }
};

/// manage small chunks of extent
// 局部加载时按起点管理连续覆盖的字节段，读完成由区间单独通知。
class BufferSpace {
  // 键是段首字节偏移，一段可以由多个底层缓冲拼接。
  using map_t = std::map<extent_len_t, ceph::bufferlist>;
public:
  // 初始为空，首个请求决定从哪里开始分配。
  BufferSpace() = default;

  /// Returns true if offset~length is fully loaded
  // 只有一个连续段覆盖全部请求时才算命中。
  bool is_range_loaded(extent_len_t offset, extent_len_t length) const;

  /// Returns the bufferlist of offset~length
  // 调用前须确认整段已覆盖，返回值共享原缓冲。
  ceph::bufferlist get_buffer(extent_len_t offset, extent_len_t length) const;

  /// Returns the ranges to load, merge the buffer_map if possible
  // 为缺失部分预留空间，返回值描述调用方仍需发出的读。
  load_ranges_t load_ranges(extent_len_t offset, extent_len_t length);

  /// Converts to ptr when fully loaded
  // 覆盖整块后提取单一缓冲并清空分段表。
  ceph::bufferptr to_full_ptr(extent_len_t length);

private:
  // create and append the read-hole to
  // load_ranges_t and bl
  // 把缺口同时接入缓存链和本次设备读清单。
  static void create_hole_append_bl(
    load_ranges_t& ret,
    ceph::bufferlist& bl,
    extent_len_t hole_offset,
    extent_len_t hole_length) {
    // 为缺失的字节分配对齐存储，数据将由读请求填入。
    ceph::bufferptr hole_ptr = create_extent_ptr_rand(hole_length);
    // 先让缓存链持有该存储，再移交读目标引用。
    bl.append(hole_ptr);
    // 记录区间内偏移，后续合并链时仍能定位读入位置。
    ret.push_back(hole_offset, std::move(hole_ptr));
  }

  // create and insert the read-hole to buffer_map,
  // and append to load_ranges_t
  // returns the iterator containing the inserted read-hole
  // 左侧没有相接段时，在已知后继之前建立新的缓存段。
  auto create_hole_insert_map(
    load_ranges_t& ret,
    extent_len_t hole_offset,
    extent_len_t hole_length,
    const map_t::const_iterator& next_it) {
    // 相同起点已有段意味着本次空洞计算重叠。
    assert(!buffer_map.contains(hole_offset));
    ceph::bufferlist bl;
    // 让新链和待读清单共享第一块缓冲。
    create_hole_append_bl(ret, bl, hole_offset, hole_length);
    // 以后继为插入提示，保持按偏移递增的扫描顺序。
    auto it = buffer_map.insert(
        next_it, std::pair{hole_offset, std::move(bl)});
    // 验证新段紧邻预期后继，以便继续向右合并。
    assert(next_it == std::next(it));
    return it;
  }

  /// extent offset -> buffer, won't overlap nor contiguous
  // 每个条目覆盖一个连续区间，相邻条目之间必须有空洞。
  map_t buffer_map;
};

// 驻留和迁移状态独立于事务版本，具体归队还要检查链表钩子。
enum class extent_pin_state_t : uint8_t {
  // shared state between LRU and 2Q impl
  // 初始状态也用于已在普通 LRU 中的区间。
  Fresh = 0,
  // 已离开常驻队列，仍可因再次访问而撤销迁移。
  PendingPromote,
  // 后台事务已接手，访问路径不得再次挂链。
  Promoting,
  // 2Q impl only
  // 新逻辑区间在先进先出队列观察访问模式。
  WarmIn,
  // 热队列按最近访问顺序淘汰，入队本身不触发设备迁移。
  Hot,
  // 仅作状态上界，不能作为实际队列归属。
  Max
};
std::ostream &operator<<(std::ostream &, const extent_pin_state_t &);

class ExtentIndex;
// 同一分片内共享区间引用，事务私有视图与缓存索引分别管理。
class CachedExtent
  : public boost::intrusive_ref_counter<
      CachedExtent, boost::thread_unsafe_counter>,
    public trans_spec_view_t {
  // 版本状态决定读写归属，是否仍有在途读写另查等待对象。
  enum class extent_state_t : uint8_t {
    // 新写和重写都先放在事务写集中，重写还保留来源。
    INITIAL_WRITE_PENDING, // In Transaction::write_set and fresh_block_list,
                           // has prior_instance under rewrite
    // 对已有稳定版的修改在事务内单独可见。
    MUTATION_PENDING,      // In Transaction::write_set and mutated_block_list,
                           // has prior_instance
    // 干净版本可进入驻留队列，但读入期间仍需等待。
    CLEAN,                 // In Cache::extent_index, Transaction::read_set
                           //  during write, contents match disk, version == 0
    // 脏版本依赖日志增量，回收日志时需考虑其最早依赖。
    DIRTY,                 // Same as CLEAN, but contents do not match disk,
                           //  version > 0
    // 已有数据可读，映射元数据仍待本事务提交。
    EXIST_CLEAN,           // Similar to CLEAN, but its metadata not yet
			   //  persisted to disk.
    			   //  In Transaction::write_set and existing_block_list.
			   //  After transaction commits, state becomes CLEAN
			   //  and add extent to Cache. Modifing such extents
			   //  will cause state turn to EXIST_MUTATION_PENDING.
    // 已有区间在本事务内又被修改，提交后按脏版本管理。
    EXIST_MUTATION_PENDING,// Similar to MUTATION_PENDING, but its prior_instance
			   //  is empty.
			   //  In Transaction::write_set, existing_block_list and
			   //  mutated_block_list. State becomes DIRTY and it is
			   //  added to Cache after transaction commits.
    // 对象引用可能仍存活，失效后不能再作为有效版本使用。
    INVALID                // Part of no ExtentIndex set
  } state = extent_state_t::INVALID;
  friend std::ostream &operator<<(std::ostream &, extent_state_t);
  // allow a dummy extent to pretend it is at a specific state
  friend class onode::DummyNodeExtent;
  friend class onode::TestReplayExtent;

  // 最近一次提交内容的校验值，局部读取尚不能计算整块校验。
  uint32_t last_committed_crc = 0;

  // Points at the prior stable version while in state MUTATION_PENDING
  // or is rewriting (in state INITIAL_WRITE_PENDING).
  // 保持旧版存活，供修改或重写期间追溯来源与检测失效。
  CachedExtentRef prior_instance;

  // time of the last modification
  // 重写沿用来源的修改时间，避免把搬迁当成用户修改。
  sea_time_point modify_time = NULL_TIME;

public:
  // 将版本、地址、放置策略和所属事务一次绑定到新实例。
  void init(extent_state_t _state,
            paddr_t paddr,
            placement_hint_t hint,
            rewrite_gen_t gen,
            Transaction *trans,
            write_policy_t policy) {
    // 先确定版本角色，再写入本次分配的物理地址。
    state = _state;
    set_paddr(paddr);
    // 放置提示和代次共同描述本次写入的目标。
    user_hint = hint;
    rewrite_generation = gen;
    // 借用事务指针供私有视图查找，写策略随实例保存。
    t = trans;
    write_policy = policy;
  }

  // 记录提交或重写路径提供的修改时间。
  void set_modify_time(sea_time_point t) {
    modify_time = t;
  }

  // 供后续搬迁继承原数据的修改时间。
  sea_time_point get_modify_time() const {
    return modify_time;
  }

  /**
   *  duplicate_for_write
   *
   * Implementation should return a fresh CachedExtentRef
   * which represents a copy of *this until on_delta_write()
   * is complete, at which point the user may assume *this
   * will be in state INVALID.  As such, the implementation
   * may involve a copy of get_bptr(), or an ancillary
   * structure which defers updating the actual buffer until
   * on_delta_write().
   */
  // 派生类须隔离未提交修改，可复制内容或暂存增量。
  virtual CachedExtentRef duplicate_for_write(Transaction &t) = 0;

  /**
   * prepare_write
   *
   * Called prior to reading buffer.
   * Implemenation may use this callback to fully write out
   * updates to the buffer.
   */
  // 在读取待写缓冲之前，把延迟更新落实到可序列化内容。
  virtual void prepare_write() {}

  /**
   * prepare_commit
   *
   * Called prior to committing the transaction in which this extent
   * is living.
   */
  // 允许派生类在所属事务提交前完成关联状态调整。
  virtual void prepare_commit(Transaction &) {}

  /**
   * on_initial_write
   *
   * Called after commit of extent.  State will be CLEAN.
   * Implentation may use this call to fixup the buffer
   * with the newly available absolute get_paddr().
   */
  // 首写提交得到最终地址后，派生类可修正块内引用。
  virtual void on_initial_write() {}

  /**
   * on_fully_loaded
   *
   * Called when ptr is ready. Normally this should be used to initiate
   * the extent to be identical to CachedExtent(ptr).
   *
   * Note this doesn't mean the content is fully read, use on_clean_read for
   * this purpose.
   */
  // 整块缓冲刚就绪时建立内存视图，内容可能仍待读入。
  virtual void on_fully_loaded() {}

  // 替换底层缓冲后重新绑定派生类保存的指针。
  virtual void on_set_bptr() {}

  /**
   * on_clean_read
   *
   * Called after read of initially written extent.
   *  State will be CLEAN. Implentation may use this
   * call to fixup the buffer with the newly available
   * absolute get_paddr().
   */
  // 整块读回并取得校验信息后，才可按实际地址解释内容。
  virtual void on_clean_read() {}

  /**
   * on_delta_write
   *
   * Called after commit of delta.  State will be DIRTY.
   * Implentation may use this call to fixup any relative
   * references in the the buffer with the passed
   * record_block_offset record location.
   */
  // 增量提交后以日志记录的数据基址还原相对引用。
  virtual void on_delta_write(paddr_t record_block_offset) {}

  /**
   * on_replace_prior
   *
   * Called after the extent has replaced a previous one. State
   * of the extent must be MUTATION_PENDING. Implementation
   * may use this call to synchronize states that must be synchronized
   * with the states of Cache and can't wait till transaction
   * completes.
   */
  // 新版接替旧版时立即同步不能推迟到提交完成的关联状态。
  virtual void on_replace_prior(Transaction &) {}

  /**
   * on_invalidated
   *
   * Called after the extent is invalidated, either by Cache::invalidate_extent
   * or Transaction::add_to_retired_set. Implementation may use this
   * call to adjust states that must be changed immediately once
   * invalidated.
   */
  // 失效路径同步通知派生类撤销仍指向本实例的关系。
  virtual void on_invalidated(Transaction &t) {}
  /**
   * get_type
   *
   * Returns concrete type.
   */
  // 具体类型决定缓存分类和日志增量的解释方式。
  virtual extent_types_t get_type() const = 0;

  /**
   * clear_delta
   *
   * clear the mutation delta buffer of the cached extent.
   */
  // 丢弃派生类暂存的修改记录，避免重复编码。
  virtual void clear_delta() {}

  // 基类默认代表物理区间，逻辑派生类必须覆盖此判断。
  virtual bool is_logical() const {
    assert(!is_logical_type(get_type()));
    assert(is_physical_type(get_type()));
    return false;
  }

  // 默认参与事务冲突判断，特殊类型可另行限制。
  virtual bool may_conflict() const {
    return true;
  }

  // 将来源中从指定字节偏移开始的一段重写到新分配的目标。
  void rewrite(Transaction &t, CachedExtent &e, extent_len_t o, bool may_modify) {
    // 目标必须处于首写阶段，来源仍须有效。
    assert(is_initial_pending());
    assert(e.is_valid());
    // 稳定来源本身就是需要保留的旧版。
    if (e.is_stable()) {
      set_prior_instance(&e);
    } else {
      // 来源已有未提交修改时，沿其前驱追溯到修改前的版本。
      assert(e.has_mutation());
      set_prior_instance(e.prior_instance);
    }
    // 按目标长度截取来源字节，因此也支持拆成多个较小区间。
    e.get_bptr().copy_out(
      o,
      get_length(),
      get_bptr().c_str());
    // 搬迁不改变原数据的修改时间。
    set_modify_time(e.get_modify_time());
    // 允许继续修改时不能直接沿用旧校验值。
    if (!may_modify) {
      // 先继承来源校验，切片重写的调用者可再按切片重算。
      set_last_committed_crc(e.get_last_committed_crc());
    }
    // 内容复制完成后再让具体类型修正逻辑地址等关联信息。
    on_rewrite(t, e, o);
  }

  /**
   * on_rewrite
   *
   * Called when this extent is rewriting another one.
   *
   */
  // 派生类按来源和切片偏移恢复自身的重写状态。
  virtual void on_rewrite(Transaction &, CachedExtent &, extent_len_t) = 0;

  friend std::ostream &operator<<(std::ostream &, extent_state_t);
  virtual std::ostream &print_detail(std::ostream &out) const { return out; }
  std::ostream &print(std::ostream &out) const;

  /**
   * get_delta
   *
   * Must return a valid delta usable in apply_delta() in submit_transaction
   * if state == MUTATION_PENDING.
   */
  // 提取本次修改的增量供日志记录编码。
  virtual ceph::bufferlist get_delta() = 0;

  /**
   * apply_delta
   *
   * bl is a delta obtained previously from get_delta.  The versions will
   * match.  Implementation should mutate buffer based on bl.  base matches
   * the address passed on_delta_write.
   *
   * Implementation *must* use set_last_committed_crc to update the crc to
   * what the crc of the buffer would have been at submission.  For physical
   * extents that use base to adjust internal record-relative deltas, this
   * means that the crc should be of the buffer after applying the delta,
   * but before that adjustment.  We do it this way because the crc in the
   * commit path does not yet know the record base address.
   *
   * LogicalCachedExtent overrides this method and provides a simpler
   * apply_delta override for LogicalCachedExtent implementers.
   */
  // 回放时应用记录中的增量，并按该类型的地址约定更新校验。
  virtual void apply_delta_and_adjust_crc(
    paddr_t base, const ceph::bufferlist &bl) = 0;

  /**
   * complete_load
   *
   * Called on dirty CachedExtent implementation after replay.
   * Implementation should perform any reads/in-memory-setup
   * necessary. (for instance, the lba implementation will use this
   * to load in lba_manager blocks)
   */
  // 回放后补读依赖数据可能向上层返回输入输出错误。
  using complete_load_ertr = crimson::errorator<
    crimson::ct_error::input_output_error>;
  // 无额外加载需求的类型直接交回已完成的结果。
  virtual complete_load_ertr::future<> complete_load() {
    return complete_load_ertr::now();
  }

  /**
   * cast
   *
   * Returns a TCachedExtentRef of the specified type.
   * TODO: add dynamic check that the requested type is actually correct.
   */
  // 调用者先核对具体类型，静态转换只增加引用而不检查类型。
  template <typename T>
  TCachedExtentRef<T> cast() {
    return TCachedExtentRef<T>(static_cast<T*>(this));
  }
  // 从只读实例取得的派生引用仍保持只读。
  template <typename T>
  TCachedExtentRef<const T> cast() const {
    return TCachedExtentRef<const T>(static_cast<const T*>(this));
  }

  /// Returns true if extent can be mutated in an open transaction,
  /// equivalent to !is_data_stable.
  // 仅首写或正在修改的两类副本允许事务写入。
  bool is_mutable() const {
    return state == extent_state_t::INITIAL_WRITE_PENDING ||
      state == extent_state_t::MUTATION_PENDING ||
      state == extent_state_t::EXIST_MUTATION_PENDING;
  }

  /// Returns true if extent is part of an open transaction,
  /// equivalent to !is_stable.
  // 已有干净区间虽不可直接修改，元数据仍属于待提交事务。
  bool is_pending() const {
    return is_mutable() || state == extent_state_t::EXIST_CLEAN;
  }

  /// Returns true if extent has a pending delta
  // 两种增量修改状态都需要考虑尚未提交的变化。
  bool has_mutation() const {
    return state == extent_state_t::MUTATION_PENDING
      || state == extent_state_t::EXIST_MUTATION_PENDING;
  }

  // 仅识别带稳定前驱的普通修改，排除已有映射的首次修改。
  bool is_mutation_pending() const {
    return state == extent_state_t::MUTATION_PENDING;
  }

  /// Returns true if extent is a fresh extent
  // 首写状态也涵盖搬迁到新位置的区间。
  bool is_initial_pending() const {
    return state == extent_state_t::INITIAL_WRITE_PENDING;
  }

  // 有来源的首写才是重写，普通新分配没有前驱。
  bool is_rewrite() {
    return is_initial_pending() && get_prior_instance();
  }

  /// Ruturns true if data is persisted while metadata isn't
  // 数据已存在且本事务还没有对它生成增量。
  bool is_exist_clean() const {
    return state == extent_state_t::EXIST_CLEAN;
  }

  /// Returns true if the extent with EXTIST_CLEAN is modified
  // 识别从已有干净数据转入的增量修改。
  bool is_exist_mutation_pending() const {
    return state == extent_state_t::EXIST_MUTATION_PENDING;
  }

  /// Returns true iff extent is stable (shared among transactions),
  /// equivalent to !is_pending()
  // 干净版和脏版均可成为共享版本，仍可能等待提交完成。
  bool is_stable() const {
    return state == extent_state_t::CLEAN
        || state == extent_state_t::DIRTY;
  }

  /// Returns true iff extent is stable and not io-pending
  // 共享版本还须没有在途读写才可直接使用。
  bool is_stable_ready() const {
    return is_stable() && !is_pending_io();
  }

  /// Returns true if extent can not be mutated,
  /// equivalent to !is_mutable.
  // 已有干净数据即使映射待提交，也满足数据稳定条件。
  bool is_data_stable() const {
    return is_stable() || is_exist_clean();
  }

  /// Returns iff extent is DIRTY
  // 脏版本的最新内容需结合日志增量恢复。
  bool is_stable_dirty() const {
    return state == extent_state_t::DIRTY;
  }

  /// Returns iff extent is CLEAN
  // 只有稳定干净版可按普通缓存队列规则驻留。
  bool is_stable_clean() const {
    return state == extent_state_t::CLEAN;
  }

  /// Returns iff extent is CLEAN and io-pending
  // 干净状态与在途等待可以同时存在。
  bool is_stable_clean_pending() const {
    return is_stable_clean() && is_pending_io();
  }

  /// Returns true if extent has not been superceded or retired
  // 只排除失效状态，不保证对指定事务可见。
  bool is_valid() const {
    return state != extent_state_t::INVALID;
  }

  /// Returns true if extent or prior_instance has been invalidated
  // 当前副本即使有效，其依赖的旧版也可能已经失效。
  bool has_been_invalidated() const {
    return !is_valid() || (prior_instance && !prior_instance->is_valid());
  }

  // 等待对象存在表示读入或提交尚未发出完成通知。
  bool is_pending_io() const {
    return io_wait.has_value();
  }

  /// Return journal location of oldest relevant delta, only valid while DIRTY
  // 只有脏版本才按日志序号追踪回收依赖。
  auto get_dirty_from() const {
    ceph_assert(is_stable_dirty());
    return dirty_from;
  }

  /// Return true if extent is fully loaded or is about to be fully loaded (call 
  /// wait_io() in this case)
  // 整块缓冲与分段表互斥，覆盖完整不代表设备读已结束。
  bool is_fully_loaded() const {
    // 有整块缓冲时，已覆盖长度必须与总长度相等。
    if (ptr.has_value()) {
      // length == 0 iff root
      assert(length == loaded_length);
      assert(!buffer_space.has_value());
      return true;
    } else { // ptr is std::nullopt
      // 局部覆盖必须保留分段表，以定位下次读取的空洞。
      assert(length > loaded_length);
      assert(buffer_space.has_value());
      return false;
    }
  }

  /// Return true if range offset~_length is loaded
  // 按区间内字节范围检查覆盖情况，调用方另行等待在途读。
  bool is_range_loaded(extent_len_t offset, extent_len_t _length) {
    // 起点与长度都须整页对齐，范围非空且不得越界。
    assert(is_aligned(offset, CEPH_PAGE_SIZE));
    assert(is_aligned(_length, CEPH_PAGE_SIZE));
    assert(_length > 0);
    assert(offset + _length <= length);
    // 已有完整缓冲即可覆盖任何合法子区间。
    if (is_fully_loaded()) {
      return true;
    }
    // 局部加载时由分段表检查是否跨过空洞。
    return buffer_space->is_range_loaded(offset, _length);
  }

  /// Get buffer by given offset and _length.
  // 取出已经覆盖的字节切片，此处不会发起缺页读取。
  ceph::bufferlist get_range(extent_len_t offset, extent_len_t _length) {
    assert(is_range_loaded(offset, _length));
    ceph::bufferlist res;
    if (is_fully_loaded()) {
      // 整块缓冲可直接按区间内偏移建立共享切片。
      res.append(ceph::bufferptr(get_bptr(), offset, _length));
    } else {
      // 分段缓冲需先把偏移换算到对应链内。
      res = buffer_space->get_buffer(offset, _length);
    }
    return res;
  }

  /**
   * get_paddr
   *
   * Returns current address of extent.  If is_initial_pending(), address will
   * be relative, otherwise address will be absolute.
   */
  // 读取当前物理地址，内联首写提交前可能仍相对记录定位。
  paddr_t get_paddr() const { return poffset; }

  /// Returns length of extent data in disk
  // 返回完整区间的字节数，根对象允许为零。
  extent_len_t get_length() const {
    return length;
  }

  /// Returns length of partially loaded extent data in cache
  // 返回已分配覆盖的字节数，供驻留队列按增量计费。
  extent_len_t get_loaded_length() const {
    return loaded_length;
  }

  /// Returns version, get_version() == 0
  /// iff CLEAN/EXIST_CLEAN/INITIAL_WRITE_PENDING
  // 以首写后的增量次数区分同一物理地址的版本。
  extent_version_t get_version() const {
    return version;
  }

  /// Returns crc32c of buffer
  // 默认以 1 为初值对整块内容计算校验，局部缓冲不能走此路径。
  virtual uint32_t calc_crc32c() const {
    return ceph_crc32c(
      1,
      reinterpret_cast<const unsigned char *>(get_bptr().c_str()),
      get_length());
  }

  /// Get ref to raw buffer
  // 可写访问要求整块存储已经建立。
  virtual bufferptr &get_bptr() {
    assert(ptr.has_value());
    return *ptr;
  }
  // 只读访问同样要求整块缓冲存在。
  virtual const bufferptr &get_bptr() const {
    assert(ptr.has_value());
    return *ptr;
  }

  /// Compare by paddr
  // 物理索引按起始地址排序，不以版本号区分节点。
  friend bool operator< (const CachedExtent &a, const CachedExtent &b) {
    return a.poffset < b.poffset;
  }
  // 逆序比较也只看物理起点。
  friend bool operator> (const CachedExtent &a, const CachedExtent &b) {
    return a.poffset > b.poffset;
  }
  // 地址相等并不能证明两个引用指向同一个版本。
  friend bool operator== (const CachedExtent &a, const CachedExtent &b) {
    return a.poffset == b.poffset;
  }

  // 最后一个引用释放时，仍在物理索引中的实例会自行摘链。
  virtual ~CachedExtent();

  // 取出放置路径使用的写入提示。
  placement_hint_t get_user_hint() const {
    return user_hint;
  }

  // 读取新写或下一次重写指定的目标代次。
  rewrite_gen_t get_rewrite_generation() const {
    return rewrite_generation;
  }

  // 同时清除提示和目标代次，避免后续沿用旧放置决策。
  void invalidate_hints() {
    user_hint = PLACEMENT_HINT_NULL;
    rewrite_generation = NULL_GENERATION;
  }

  /// assign the target rewrite generation for the followup rewrite
  // 为下一次重写指定目标代次，可附带更具体的放置提示。
  void set_target_rewrite_generation(
    rewrite_gen_t gen,
    placement_hint_t hint = PLACEMENT_HINT_NULL) {
    // 显式提示优先于通用重写标记。
    if (hint != PLACEMENT_HINT_NULL) {
      user_hint = hint;
    } else {
      // 未指定提示时仍要表明这是重写。
      user_hint = placement_hint_t::REWRITE;
    }
    rewrite_generation = gen;
  }

  // 原地重写沿用记录外写入的代次标记。
  void set_inplace_rewrite_generation() {
    user_hint = placement_hint_t::REWRITE;
    rewrite_generation = OOL_GENERATION;
  }

  // 以记录相对地址识别尚待换算的内联写入。
  bool is_inline() const {
    return poffset.is_record_relative();
  }

  // 取出更新映射所需的旧地址，保存的地址只能消费一次。
  paddr_t get_prior_paddr_and_reset() {
    // 未发生需追踪的地址变化时直接使用当前地址。
    if (!prior_poffset) {
      return poffset;
    }
    auto ret = *prior_poffset;
    // 清空快照，允许后续地址变更再记录前值。
    prior_poffset.reset();
    return ret;
  }

  // 撤销实例有效性并同步通知具体区间类型。
  void set_invalid(Transaction &t);

  // a rewrite extent has an invalid prior_instance,
  // and a mutation_pending extent has a valid prior_instance
  // 返回持有引用的前驱，普通新写可能没有前驱。
  CachedExtentRef get_prior_instance() const {
    return prior_instance;
  }

  // 获取已保存的校验值，不触发重新计算。
  uint32_t get_last_committed_crc() const {
    return last_committed_crc;
  }

  /// Returns true if the extent part of the open transaction
  // 必须既是待提交版本又归属于指定事务。
  bool is_pending_in_trans(transaction_id_t id) const;

  // 判断现有引用能否继续使用时，同时说明不可见的原因。
  enum class viewable_state_t {
    // 共享版仍是当前事务应读的版本。
    stable,                // viewable
    // 当前引用就是事务自己的待提交实例。
    pending,               // viewable
    // 当前事务已经退休这段共享数据。
    stable_become_retired, // unviewable
    // 当前事务已有另一个待提交副本。
    stable_become_pending, // unviewable
  };

  /**
   * is_viewable_by_trans
   *
   * Check if this extent is still viewable by transaction t.
   *
   * Precondition: *this was previously visible to t, which indicates
   * this extent is either in the read set of t or created(pending) by t.
   */
  // 返回可用标志和原因，调用前须保证实例有效且共享版已就绪。
  std::pair<bool, viewable_state_t>
  is_viewable_by_trans(Transaction &t);

  // 读取驻留状态，普通 LRU 还需结合挂链情况区分是否驻留。
  extent_pin_state_t get_pin_state() const {
#ifndef NDEBUG
    using crimson::common::get_conf;
    auto type = get_conf<std::string>("seastore_cachepin_type");
    if (type == "LRU") {
      assert(pin_state <= extent_pin_state_t::Promoting);
    } else if (type == "2Q") {
      assert(pin_state < extent_pin_state_t::Max);
    } else {
      ceph_abort("invalid seastore_cachepin_type(LRU or 2Q)");
    }
#endif
    return pin_state;
  }

  // 记录队列交接阶段，实际摘链与引用转移由队列执行。
  void set_pin_state(extent_pin_state_t state) {
    pin_state = state;
#ifndef NDEBUG
    using crimson::common::get_conf;
    auto type = get_conf<std::string>("seastore_cachepin_type");
    if (type == "LRU") {
      assert(pin_state <= extent_pin_state_t::Promoting);
    } else if (type == "2Q") {
      assert(pin_state < extent_pin_state_t::Max);
    } else {
      ceph_abort("invalid seastore_cachepin_type(LRU or 2Q)");
    }
#endif
  }

  // 取上次访问的右端，用于淘汰后识别顺序续读。
  extent_len_t get_last_touch_end() const {
    return last_touch_end;
  }

  // 保存区间内的排他结束偏移，零保留给尚无访问记录的情况。
  void set_last_touch_end(extent_len_t touch_end) {
    assert(touch_end != 0);
    last_touch_end = touch_end;
  }

  // 识别热层副本对应的影子区间，缓存触碰路径会跳过它。
  bool is_shadow_extent() const {
    return is_shadow;
  }

  // 建立冷热副本关系时标记影子身份。
  void set_shadow_extent(bool b) {
    is_shadow = b;
  }

  // 取得本实例随写入传递的策略。
  write_policy_t get_write_policy() const {
    return write_policy;
  }

  // 允许放置路径更新当前写入策略。
  void set_write_policy(write_policy_t w) {
    write_policy = w;
  }

  // 恢复默认回写策略，清除先前的特殊选择。
  void reset_write_policy() {
    write_policy = write_policy_t::WRITE_BACK;
  }

private:
  friend struct paddr_cmp;
  friend struct ref_paddr_cmp;
  friend class ExtentIndex;
  friend struct trans_retired_extent_link_t;

  /// Pointer to containing index (or null)
  // 反向指向当前物理索引，空值表示无需在析构时摘链。
  ExtentIndex *parent_index = nullptr;

  /// hook for intrusive extent_index
  // 物理索引钩子独立于事务视图和驻留链表。
  boost::intrusive::set_member_hook<> extent_index_hook;
  // 让有序索引直接使用实例内嵌的树节点。
  using index_member_options = boost::intrusive::member_hook<
    CachedExtent,
    boost::intrusive::set_member_hook<>,
    &CachedExtent::extent_index_hook>;
  // 同一实例只能通过该钩子进入一个物理地址集合。
  using index = boost::intrusive::set<CachedExtent, index_member_options>;
  friend class ExtentIndex;
  friend class Transaction;

  // 检查实际树链接，配合所属索引指针核对摘链操作。
  bool is_linked_to_index() {
    return extent_index_hook.is_linked();
  }

  // 只判断主链表钩子是否占用，具体归属由状态区分。
  bool is_linked_to_list() {
    return primary_ref_list_hook.is_linked();
  }

  /// hook for intrusive ref list (mainly dirty or lru list)
  // 脏链、干净驻留队列和候选队列复用此钩子，转移前必须摘链。
  boost::intrusive::list_member_hook<> primary_ref_list_hook;
  // 指定各主链表共享的成员钩子位置。
  using primary_ref_list_member_options = boost::intrusive::member_hook<
    CachedExtent,
    boost::intrusive::list_member_hook<>,
    &CachedExtent::primary_ref_list_hook>;
  // 侵入式链表自身不增加引用，持有者须另行维护对象寿命。
  using primary_ref_list = boost::intrusive::list<
    CachedExtent,
    primary_ref_list_member_options>;

  /**
   * dirty_from
   *
   * Encodes ordering token for primary_ref_list -- dirty_from when dirty
   */
  // 脏链按最早依赖的日志位置排序，提交尚未确定位置时可为待定值。
  journal_seq_t dirty_from;

  /// cache data contents, std::nullopt iff partially loaded
  // 覆盖完整时持有整块缓冲，根对象也保留零长缓冲。
  std::optional<ceph::bufferptr> ptr;

  /// disk data length, 0 iff root
  // 物理区间总字节数，根对象为零。
  extent_len_t length;

  /// loaded data length, <length iff partially loaded
  // 已有缓冲覆盖的字节总数，分散的多段只累计实际覆盖量。
  extent_len_t loaded_length;

  /// manager of buffer pieces for ObjectDataBLock
  /// valid iff partially loaded
  // 仅部分加载时存在，按偏移保存对象数据的各段缓冲。
  std::optional<BufferSpace> buffer_space;

  /// number of deltas since initial write
  // 自首写以来的增量版本号，初值零。
  extent_version_t version = 0;

  /// last writer that accessed this stable extent, see
  /// Transaction::maybe_add_to_read_set()
  // 最近访问此稳定版的写事务编号，供读集去重使用。
  transaction_id_t last_access_trans_id = TRANS_ID_NULL;

  /// address of original block -- record relative iff is_initial_pending()
  // 物理起点兼作索引键，内联首写可暂存记录相对地址。
  paddr_t poffset;

  /// relative address before ool write, used to update mapping
  // 记录外写入改变地址时保留映射更新所需的原地址。
  std::optional<paddr_t> prior_poffset = std::nullopt;

  // 每个实例只允许一轮在途等待，多个读者共享完成事件。
  struct io_wait_t {
    // 完成方只需兑现一次，所有已取得的共享结果都会就绪。
    seastar::shared_promise<> pr;  /// completes when the I/O finishes
    // 保存进入等待前的版本状态，当前状态可提前切换。
    extent_state_t from_state;     /// state before entering the wait
  };

  // 空值表示此刻无需等待本实例的读写。
  std::optional<io_wait_t> io_wait;

  // 在发起读或准备提交时先建立等待，再发布目标状态。
  void set_io_wait(extent_state_t new_state) {
    // 禁止覆盖上一轮尚未完成的通知对象。
    ceph_assert(!io_wait);
    // 用原状态构造等待记录，随后才能切换为新状态。
    io_wait.emplace(seastar::shared_promise<>(), state);
    state = new_state;
    // 进入等待的目标必须满足数据稳定条件。
    assert(is_data_stable());
  }

  // 由读入或提交的完成路径统一唤醒等待者。
  void complete_io() {
    ceph_assert(io_wait.has_value());
    // 兑现共享承诺后再移除本轮等待记录。
    io_wait->pr.set_value();
    io_wait = std::nullopt;
  }

  // 后到的访问者复用同一轮读写结果。
  seastar::future<> wait_io() {
    // 无在途操作时直接返回就绪结果。
    if (!io_wait) {
      return seastar::now();
    } else {
      // 每个等待者取得独立的共享结果，无需重复发起读写。
      return io_wait->pr.get_shared_future();
    }
  }

  // 返回借用的事务视图，已被该事务退休时可能为空。
  CachedExtent* maybe_get_transactional_view(Transaction &t);

  // 放置提示初始未指定，分配或重写时补充。
  placement_hint_t user_hint = PLACEMENT_HINT_NULL;

  // 新实例默认采用回写策略。
  write_policy_t write_policy = write_policy_t::WRITE_BACK;

  // the target rewrite generation for the followup rewrite
  // or the rewrite generation for the fresh write
  // 记录目标写入代次，空值表示尚未指定。
  rewrite_gen_t rewrite_generation = NULL_GENERATION;

  // save the end offset of the most recent of extent touching,
  // see Cache::touch_extent_by_range() and ExtentPinboardTwoQ.
  // 最近一次触碰的区间内结束偏移，按字节计且不含该位置。
  extent_len_t last_touch_end = 0;

  // This field is used by ExtentPinboard
  // 初始驻留状态由具体缓存算法结合主链表钩子解释。
  extent_pin_state_t pin_state = extent_pin_state_t::Fresh;

  // 影子实例与热层副本关联，默认新建实例为普通区间。
  bool is_shadow = false;

protected:
  // 稳定版按事务编号反查各自的修改副本。
  trans_view_set_t mutation_pending_extents;
  // 稳定版反查哪些事务已退休它，集合节点由对应退休记录持有。
  trans_view_set_t retired_transactions;

  // 禁止移动实例，以免已有侵入式链接和借用指针失效。
  CachedExtent(CachedExtent &&other) = delete;

  /// construct a fully loaded CachedExtent
  // 接管完整缓冲时，总长度与已覆盖长度从一开始就一致。
  explicit CachedExtent(ceph::bufferptr &&_ptr)
    : length(_ptr.length()),
      loaded_length(_ptr.length()) {
    ptr = std::move(_ptr);

    // 外部提供的缓冲须页对齐且非空。
    assert(ptr->is_page_aligned());
    assert(length > 0);
    assert(is_fully_loaded());
    // must call init() to fully initialize
  }

  /// construct a partially loaded CachedExtent
  /// must be identical with CachedExtent(ptr) after on_fully_loaded()
  // 只给出总长度时先建立空分段表，按后续读请求分配内存。
  explicit CachedExtent(extent_len_t _length)
    : length(_length),
      loaded_length(0),
      buffer_space(std::in_place) {
    // 局部加载构造不接受零长根对象。
    assert(is_aligned(length, CEPH_PAGE_SIZE));
    assert(length > 0);
    assert(!is_fully_loaded());
    // must call init() to fully initialize
  }

  /// construct new CachedExtent, will deep copy the buffer
  // 深复制保留版本和地址信息，给修改副本独立的内容存储。
  CachedExtent(const CachedExtent &other)
    : state(other.state),
      dirty_from(other.dirty_from),
      length(other.get_length()),
      loaded_length(other.get_loaded_length()),
      version(other.version),
      poffset(other.poffset) {
    // the extent must be fully loaded before CoW
    // 复制前必须补齐所有分段，不能只复制部分数据。
    assert(other.is_fully_loaded());
    assert(is_aligned(length, CEPH_PAGE_SIZE));
    // 普通区间分配同样大小的独立对齐缓冲。
    if (length > 0) {
      ptr = create_extent_ptr_rand(length);
      // 从头复制完整内容，隔离对新副本的修改。
      other.ptr->copy_out(0, length, ptr->c_str());
    } else { // length == 0, must be root
      // 根对象没有数据字节，仍用空缓冲表示完整覆盖。
      ptr = ceph::bufferptr(0);
    }

    assert(is_fully_loaded());
  }

  // 显式标记允许共享底层缓冲的构造路径。
  struct share_buffer_t {};
  /// construct new CachedExtent, will shallow copy the buffer
  // 共享构造保留版本元数据，调用者须处理新旧实例的数据同步。
  CachedExtent(const CachedExtent &other, share_buffer_t)
    : state(other.state),
      dirty_from(other.dirty_from),
      // 复制缓冲引用，两个实例暂时指向同一存储。
      ptr(other.ptr),
      length(other.get_length()),
      loaded_length(other.get_loaded_length()),
      version(other.version),
      poffset(other.poffset) {
    // the extent must be fully loaded before CoW
    // 共享路径只接受已完整覆盖的非空区间。
    assert(other.is_fully_loaded());
    assert(is_aligned(length, CEPH_PAGE_SIZE));
    assert(length > 0);
    assert(is_fully_loaded());
  }

  // 0 length is only possible for the RootBlock
  // 单独标识没有磁盘数据区的根对象构造。
  struct root_construct_t {};
  // 根对象无需读入数据即可满足整块访问条件。
  CachedExtent(root_construct_t)
    : ptr(ceph::bufferptr(0)),
      length(0),
      loaded_length(0) {
    assert(is_fully_loaded());
    // must call init() to fully initialize
  }

  friend class Cache;
  friend class ExtentQueue;
  friend class ExtentPinboardLRU;
  friend class ExtentPinboardTwoQ;
  friend class ExtentPromoter;
  // 转发具体类型的构造参数并立即用侵入式引用接管实例。
  template <typename T, typename... Args>
  static TCachedExtentRef<T> make_cached_extent_ref(
    Args&&... args) {
    return new T(std::forward<Args>(args)...);
  }

  // 无参创建时同样由返回的强引用维持对象寿命。
  template <typename T>
  static TCachedExtentRef<T> make_cached_extent_ref() {
    return new T();
  }

  /**
   * on_data_commit
   *
   * Called when the current extent's ptr is shared with
   * its prior instance, this should only be used when
   * commit extent rewriting transactions, e.g. TRIM_DIRTY
   * and CLEANER
   */
  // 重写提交时为共享前驱缓冲的派生类提供数据同步时机。
  virtual void on_data_commit() {}

  /**
   * reapply_delta
   *
   * Called when there's need to reapply the current extent's
   * deltas, this happens when the rewritting transaction
   * overwrite the data of mutation pending extents, which erase
   * all modifications and make the deltas needed to be reapplied
   */
  // 重写覆盖了待提交修改时，派生类可重新应用保留的增量。
  virtual void reapply_delta() {}

  // 不再依赖旧版时释放对它的强引用。
  void reset_prior_instance() {
    prior_instance.reset();
  }

  /**
   * Called when updating extents' last_committed_crc, some extents may
   * have in-extent checksum fields, like LBA/backref nodes, which are
   * supposed to be updated in this method.
   */
  // 带内嵌校验字段的类型可在此同步写入校验值。
  virtual void update_in_extent_chksum_field(uint32_t) {}

  // 建立唯一前驱关系，禁止直接覆盖已有引用。
  void set_prior_instance(CachedExtentRef p) {
    assert(!prior_instance);
    prior_instance = p;
  }

  /// Sets last_committed_crc
  // 只保存校验结果，块内字段由对应类型另行同步。
  void set_last_committed_crc(uint32_t crc) {
    last_committed_crc = crc;
  }

  // 变更物理起点时按需保留更新映射所需的旧值。
  void set_paddr(paddr_t offset, bool need_update_mapping = false) {
    // 只有后续还要修正映射时才保存旧地址。
    if (need_update_mapping) {
      // 上一份地址快照必须已被消费，避免丢掉原映射键。
      assert(!prior_poffset);
      prior_poffset = poffset;
    }
    // 保存旧值后才可公布新地址。
    poffset = offset;
  }

  /// set bufferptr
  // 用传入缓冲替换整块存储，并通知派生类重建内部引用。
  void set_bptr(ceph::bufferptr &&nptr) {
    ptr = nptr;
    // 新缓冲已安装，回调可重新取得其数据指针。
    on_set_bptr();
  }
  // 左值缓冲也通过共享引用绑定，调用者仍保有原引用。
  void set_bptr(ceph::bufferptr &nptr) {
    ptr = nptr;
    // 同步刷新依赖缓冲地址的派生状态。
    on_set_bptr();
  }

  /**
   * maybe_generate_relative
   *
   * There are three kinds of addresses one might want to
   * store within an extent:
   * - addr for a block within the same transaction relative to the
   *   physical location of this extent in the
   *   event that we will read it in the initial read of the extent
   * - addr relative to the physical location of the next record to a
   *   block within that record to contain a delta for this extent in
   *   the event that we'll read it from a delta and overlay it onto a
   *   dirty representation of the extent.
   * - absolute addr to a block already written outside of the current
   *   transaction.
   *
   * This helper checks addr and the current state to create the correct
   * reference.
   */
  // 根据引用将随首写还是增量持久化，选择相对地址的基准。
  paddr_t maybe_generate_relative(paddr_t addr) {
    // 首写块内引用同一记录中的目标时，以当前块为新基准。
    if (is_initial_pending() && addr.is_record_relative()) {
      return addr.block_relative_to(get_paddr());
    } else {
      // 增量可保留记录相对地址，绝对地址则原样传递。
      ceph_assert(!addr.is_record_relative() || has_mutation());
      return addr;
    }
  }

  /// Returns the ranges to load, convert to fully loaded is possible
  // 预留缺失字节并返回读目标，实际设备读取由缓存层提交。
  load_ranges_t load_ranges(extent_len_t offset, extent_len_t _length) {
    // 局部请求必须整页对齐、非空、位于区间内且尚未完整覆盖。
    assert(is_aligned(offset, CEPH_PAGE_SIZE));
    assert(is_aligned(_length, CEPH_PAGE_SIZE));
    assert(_length > 0);
    assert(offset + _length <= length);
    assert(!is_fully_loaded());

    // 首次请求就覆盖整块时，直接分配最终缓冲。
    if (loaded_length == 0 && _length == length) {
      assert(offset == 0);
      // skip rebuilding the buffer from buffer_space
      ptr = create_extent_ptr_rand(length);
      // 先更新覆盖长度并撤销空分段表，再通知派生类。
      loaded_length = _length;
      buffer_space.reset();
      assert(is_fully_loaded());
      // 此时可绑定缓冲地址，设备内容仍未读回。
      on_fully_loaded();
      load_ranges_t ret;
      // 整块作为唯一读目标，读入后无需再拼接。
      ret.push_back(offset, *ptr);
      return ret;
    }

    // 局部请求交给分段表合并，只返回新增的空洞。
    load_ranges_t ret = buffer_space->load_ranges(offset, _length);
    // 按新增字节计费，重叠的已缓存部分不能重复累计。
    loaded_length += ret.length;
    assert(length >= loaded_length);
    // 最后一批空洞补齐后切换到整块表示。
    if (length == loaded_length) {
      // convert to fully loaded
      // 收拢分段时可能重新分配存储，原有读目标随后要重定位。
      ptr = buffer_space->to_full_ptr(length);
      // 清除分段表示，保证回调看到一致的整块状态。
      buffer_space.reset();
      assert(is_fully_loaded());
      // 让派生类绑定最终存储，再将读目标交给缓存层。
      on_fully_loaded();
      // adjust ret since the ptr has been rebuild
      // 逐一重建本批切片，避免设备把数据写进合并前的旧缓冲。
      for (load_range_t& range : ret.ranges) {
        auto range_length = range.ptr.length();
        // 保留原偏移和长度，只切换底层存储。
        range.ptr = ceph::bufferptr(*ptr, range.offset, range_length);
      }
    }
    return ret;
  }

  friend class crimson::os::seastore::SegmentedAllocator;
  friend class crimson::os::seastore::TransactionManager;
  friend class crimson::os::seastore::ExtentPlacementManager;
  friend class LBAMapping;
  friend class ::btree_lba_manager_test;
  friend class ::lba_btree_test;
  friend class ::btree_test_base;
  friend class ::cache_test_t;
  template <typename, typename, typename>
  friend class ParentNode;
};

std::ostream &operator<<(std::ostream &, CachedExtent::extent_state_t);
std::ostream &operator<<(std::ostream &, CachedExtent::viewable_state_t);
std::ostream &operator<<(std::ostream &, const CachedExtent&);

/// Compare extents by paddr
// 允许直接用物理地址在区间树中查找，无需构造临时区间。
struct paddr_cmp {
  // 用查询地址与节点起点比较，定位严格靠右的节点。
  bool operator()(paddr_t lhs, const CachedExtent &rhs) const {
    return lhs < rhs.poffset;
  }
  // 反向比较用于查找第一个起点不小于给定地址的节点。
  bool operator()(const CachedExtent &lhs, paddr_t rhs) const {
    return lhs.poffset < rhs;
  }
};

// trans_retired_extent_link_t is used to link stable extents with
// the transactions that retired them. With this link, we can find
// out whether an extent has been retired by a specific transaction
// in a way that's more efficient than searching through the transaction's
// retired_set (Transaction::is_retired())
// 同一条退休记录把事务按地址的查找与区间按事务的查找连接起来。
struct trans_retired_extent_link_t {
  // 事务持有旧版，确保提交回收前地址和长度仍可读取。
  CachedExtentRef extent;
  // We use trans_spec_view_t instead of transaction_id_t, so that,
  // when a transaction is deleted or reset, we can efficiently remove
  // that transaction from the extents' extent-transaction link set.
  // Otherwise, we have to search through each extent's "retired_transactions"
  // to remove the transaction
  // 此成员先于区间引用析构，自动撤销区间上的反向链接。
  trans_spec_view_t trans_view;
  // 构造退休项时同时登记发起事务，无需扫描整个退休集合。
  trans_retired_extent_link_t(CachedExtentRef extent, Transaction &t)
    : extent(extent), trans_view{t}
  {
    // 反向登记只面向共享稳定版，私有副本另走失效路径。
    assert(extent->is_stable());
    // 将事务视图挂入旧版，使本事务后续查询能识别退休状态。
    extent->retired_transactions.insert(trans_view);
  }
};

/// Compare extent refs by paddr
// 退休集合一律按物理起点排序，支持多种等价查找键。
struct ref_paddr_cmp {
  // 启用异构查找，避免为查询临时建立退休链接。
  using is_transparent = paddr_t;
  // 两条退休记录通过各自持有的区间比较起点。
  bool operator()(
    const trans_retired_extent_link_t &lhs,
    const trans_retired_extent_link_t &rhs) const {
    return lhs.extent->poffset < rhs.extent->poffset;
  }
  // 从裸地址向右查找对应退休记录。
  bool operator()(
    const paddr_t &lhs,
    const trans_retired_extent_link_t &rhs) const {
    return lhs < rhs.extent->poffset;
  }
  // 从退休记录反向比较地址以确定键是否相等。
  bool operator()(
    const trans_retired_extent_link_t &lhs,
    const paddr_t &rhs) const {
    return lhs.extent->poffset < rhs;
  }
  // 已持有区间引用时直接取起点参与查找。
  bool operator()(
    const CachedExtentRef &lhs,
    const trans_retired_extent_link_t &rhs) const {
    return lhs->poffset < rhs.extent->poffset;
  }
  // 反向比较也忽略引用身份，只按物理地址判等。
  bool operator()(
    const trans_retired_extent_link_t &lhs,
    const CachedExtentRef &rhs) const {
    return lhs.extent->poffset < rhs->poffset;
  }
};

// 顺序保存地址与区间引用对，允许调用者指定地址和区间类型。
template <typename T, typename C>
class addr_extent_list_base_t
  : public std::list<std::pair<T, C>> {};

// 物理地址列表通过强引用保留各个区间。
using pextent_list_t = addr_extent_list_base_t<paddr_t, CachedExtentRef>;

// 按给定比较器组织带地址语义的集合，键由元素自身提供。
template <typename T, typename C, typename Cmp>
class addr_extent_set_base_t
  : public std::set<C, Cmp> {};

// 事务退休集合按物理起点去重，每项同时保留反向视图。
using retired_extent_set_t = addr_extent_set_base_t<
  paddr_t,
  trans_retired_extent_link_t,
  ref_paddr_cmp
  >;

// 已知具体类型时在物理地址列表中保留派生引用。
template <typename T>
using t_pextent_list_t = addr_extent_list_base_t<paddr_t, TCachedExtentRef<T>>;

/**
 * ExtentIndex
 *
 * Index of CachedExtent & by poffset, does not hold a reference,
 * user must ensure each extent is removed prior to deletion
 */
// 按物理起点维护互不重叠的区间，缓存和事务写集各自拥有索引。
class ExtentIndex {
  friend class Cache;
  // 树只链接对象，不承担延长对象寿命的职责。
  CachedExtent::index extent_index;
public:
  // 返回与请求半开区间重叠的迭代器范围，右边界不包含在内。
  auto get_overlap(paddr_t addr, extent_len_t len) {
    // 先找起点严格大于请求起点的节点。
    auto bottom = extent_index.upper_bound(addr, paddr_cmp());
    // 前驱可能从请求左侧跨入范围，不能直接略过。
    if (bottom != extent_index.begin())
      --bottom;
    // 候选段尾恰好等于请求起点也只算相邻，应从下一段开始。
    if (bottom != extent_index.end() &&
	bottom->get_paddr().add_offset(bottom->get_length()) <= addr)
      ++bottom;

    // 首个起点达到请求末尾的区间已不相交。
    auto top = extent_index.lower_bound(addr.add_offset(len), paddr_cmp());
    return std::make_pair(
      bottom,
      top
    );
  }

  // 清空树链接和反向归属，外部引用仍可继续持有区间。
  void clear() {
    // 逐个撤销所属索引指针，避免对象析构时再次摘链。
    struct cached_extent_disposer {
      void operator() (CachedExtent* extent) {
	extent->parent_index = nullptr;
      }
    };
    // 一次清除全部节点后同步归零索引字节数。
    extent_index.clear_and_dispose(cached_extent_disposer());
    bytes = 0;
  }

  // 插入前确认区间尚未归属其他索引且没有地址重叠。
  void insert(CachedExtent &extent) {
    // sanity check
    ceph_assert(!extent.parent_index);
    // 比较完整物理范围，起点不同也可能覆盖同一字节。
    auto [a, b] = get_overlap(
      extent.get_paddr(),
      extent.get_length());
    // 空迭代器范围表明没有相交节点。
    ceph_assert(a == b);

    // 挂入有序树后再建立反向归属。
    [[maybe_unused]] auto [iter, inserted] = extent_index.insert(extent);
    assert(inserted);
    extent.parent_index = this;

    // 按区间总字节数计量，与缓冲已加载多少无关。
    bytes += extent.get_length();
  }

  // 已知对象时通过成员钩子直接取得树迭代器。
  void erase(CachedExtent &extent) {
    auto it = extent_index.s_iterator_to(extent);
    // 统一走迭代器删除路径以同步归属和计量。
    erase(it);
  }

  // 从树中摘除指定节点，调用方仍负责引用的释放。
  void erase(CachedExtent::index::iterator &it) {
    auto &extent = *it;
    // 摘除前必须已有归属且树钩子仍连接。
    assert(extent.parent_index);
    assert(extent.is_linked_to_index());
    // 删除侵入式链接并保留对象供后续记账。
    [[maybe_unused]] auto erased = extent_index.erase(it);
    assert(erased);
    // 清除反向指针，防止析构时重复扣减。
    extent.parent_index = nullptr;
    bytes -= extent.get_length();
  }

  // 同一地址的新版原位接替旧版，调用方须保证排序键不变。
  void replace(CachedExtent &to, CachedExtent &from) {
    // 长度相同才能保留索引原有的字节总数。
    assert(to.get_length() == from.get_length());
    // 直接替换树节点，随后将所属索引从旧实例转给新实例。
    extent_index.replace_node(extent_index.s_iterator_to(from), to);
    from.parent_index = nullptr;
    to.parent_index = this;
  }

  // 判断是否还有物理区间挂在索引中。
  bool empty() const {
    return extent_index.empty();
  }

  // 精确匹配物理起点，查找覆盖某地址的区间需使用重叠查询。
  auto find_offset(paddr_t offset) {
    return extent_index.find(offset, paddr_cmp());
  }

  // 校验指定实例是否仍为该起点对应的当前版本。
  bool exists(CachedExtent& extent) const {
    auto iter = extent_index.find(extent.get_paddr(), paddr_cmp());
    // 没有同址节点时可直接排除。
    if (iter == extent_index.end()) {
      return false;
    }
    // 新旧版本可能同址，最后还要核对对象身份。
    return (&*iter == &extent);
  }

  // 从物理起点最小的节点开始遍历。
  auto begin() {
    return extent_index.begin();
  }

  // 返回遍历终点，也用于判定精确查找未命中。
  auto end() {
    return extent_index.end();
  }

  // 统计索引中的区间个数，零长度根也可占一个节点。
  auto size() const {
    return extent_index.size();
  }

  // 返回全部索引区间的总字节数。
  auto get_bytes() const {
    return bytes;
  }

  // 索引销毁前必须已经撤销所有链接并结清字节数。
  ~ExtentIndex() {
    assert(extent_index.empty());
    assert(bytes == 0);
  }

private:
  // 维护区间长度之和，等长版本替换不改变该值。
  uint64_t bytes = 0;
};

class LBAMapping;
/**
 * LogicalCachedExtent
 *
 * CachedExtent with associated lba mapping.
 *
 * Users of TransactionManager should be using extents derived from
 * LogicalCachedExtent.
 */
// 逻辑区间在物理版本之外维护逻辑映射身份和首次访问状态。
class LogicalCachedExtent : public CachedExtent {
public:
  // 沿用基类的整块和局部缓冲构造方式。
  using CachedExtent::CachedExtent;

  // Hook for Cache's laddr index (laddr -> cached metadata extent).
  // auto_unlink: the extent removes itself from the index upon destruction,
  // and any unlink is O(1) with no laddr re-hash. The index holds no ref, so
  // it never keeps an evicted extent alive.
  // 逻辑索引使用可自动摘链的独立钩子，不能延长对象寿命。
  using laddr_index_hook_t = boost::intrusive::unordered_set_member_hook<
    boost::intrusive::link_mode<boost::intrusive::auto_unlink>>;

  // Key extractor for the laddr index: the entry's key is always get_laddr().
  // 从逻辑区间本身提取哈希键，避免另存一份地址。
  struct laddr_index_key_of {
    // 键采用逻辑地址类型，区别于物理区间树的排序键。
    using type = laddr_t;
    // 提取时要求逻辑地址已经初始化。
    laddr_t operator()(const LogicalCachedExtent &extent) const {
      return extent.get_laddr();
    }
  };

  // Links this extent into Cache's laddr index (managed by Cache).
  // Unlinked when not indexed; while linked, the key is get_laddr().
  // 一个逻辑实例可同时挂在物理索引和逻辑地址索引上。
  laddr_index_hook_t laddr_index_hook;

  // Extent types whose extents can be in Cache's laddr index.
  // 仅为列出的逻辑元数据类型启用按逻辑起点查询。
  static constexpr bool can_be_laddr_indexed(extent_types_t type) {
    switch (type) {
    // 集合、对象节点和映射树等元数据走同一准入分支。
    case extent_types_t::COLL_BLOCK:
    case extent_types_t::ONODE_BLOCK_STAGED:
    case extent_types_t::LOG_NODE:
    case extent_types_t::OMAP_INNER:
    case extent_types_t::OMAP_LEAF:
      return true;
    // 未列出的类型包括普通对象数据，不能据此进入逻辑索引。
    default:
      return false;
    }
  }

  // Whether this extent belongs in Cache's laddr index. Cache keeps each
  // stable extent for which this is true linked: it is linked when it is
  // read by laddr, when it commits as a fresh extent, and as an absent
  // retire placeholder, and replace and erase assert that it is linked.
  // The value must not change while the extent is linked.
  // 实例挂链期间必须保持判定结果不变，以便替换和删除能找到它。
  virtual bool is_laddr_indexed() const {
    return can_be_laddr_indexed(get_type());
  }

  // 深复制继承用户访问标记，逻辑地址由后续路径设置。
  LogicalCachedExtent(const LogicalCachedExtent& other)
    : CachedExtent(other),
     seen_by_users(other.seen_by_users) {}

  // 共享缓冲的副本也沿用原实例的用户初始化状态。
  LogicalCachedExtent(const LogicalCachedExtent& other, share_buffer_t s)
    : CachedExtent(other, s),
     seen_by_users(other.seen_by_users) {}

  // 按来源和字节偏移恢复重写切片的逻辑身份。
  void on_rewrite(Transaction &t, CachedExtent &extent, extent_len_t off) final {
    // 先验证类型相同，才能把来源解释为同类逻辑区间。
    assert(get_type() == extent.get_type());
    auto &lextent = (LogicalCachedExtent&)extent;
    // 将切片偏移加到原逻辑起点，并检查能否表示为逻辑地址。
    set_laddr((lextent.get_laddr() + off).checked_to_laddr());
    // 搬迁不应触发已完成过的用户首次初始化。
    seen_by_users = lextent.seen_by_users;
    // 通用逻辑字段就绪后再让子类处理其专有关系。
    do_on_rewrite(t, lextent);
  }

  // 子类可在重写时接续来源持有的额外状态。
  virtual void do_on_rewrite(Transaction &t, LogicalCachedExtent &extent) {}

  // 区分用户已经初始化过的对象与仅因缓存或脏链而存活的对象。
  bool is_seen_by_users() const {
    return seen_by_users;
  }

  // handled under TransactionManager,
  // user should not set this by themselves.
  // 每个实例只允许在首次用户访问时设置一次标记。
  void set_seen_by_users() {
    assert(!seen_by_users);
    seen_by_users = true;
  }

  // 空地址哨兵表示尚未绑定逻辑位置。
  bool has_laddr() const {
    return laddr != L_ADDR_NULL;
  }

  // 读取前要求调用方已经完成逻辑地址绑定。
  laddr_t get_laddr() const {
    assert(laddr != L_ADDR_NULL);
    return laddr;
  }

  // 写入逻辑起点，作为哈希键时须避免在挂链期间改变它。
  void set_laddr(laddr_t nladdr) {
    laddr = nladdr;
  }

  // 逻辑增量直接按内容回放，无需用记录的物理基址换算。
  void apply_delta_and_adjust_crc(
    paddr_t base, const ceph::bufferlist &bl) final {
    // 先应用增量，确保校验覆盖更新后的内容。
    apply_delta(bl);
    // 更新已提交校验值，供后续回放校验使用。
    set_last_committed_crc(calc_crc32c());
  }

  // 逻辑派生类固定返回真，并验证类型分类与继承关系一致。
  bool is_logical() const final {
    assert(is_logical_type(get_type()));
    assert(!is_physical_type(get_type()));
    return true;
  }

  std::ostream &print_detail(std::ostream &out) const final;

  // 描述区间内修改过的连续字节范围。
  struct modified_region_t {
    // 从区间起点计算的修改起始字节偏移。
    extent_len_t offset;
    // 需处理的修改字节数。
    extent_len_t len;
  };
  // 仅支持跟踪修改范围的派生类可调用，默认实现会终止。
  virtual std::optional<modified_region_t> get_modified_region() {
    ceph_abort_msg("Unsupported");
    return std::nullopt;
  }

  // 清除修改范围也须由支持该能力的派生类实现。
  virtual void clear_modified_region() {
    ceph_abort_msg("Unsupported");
  }

  // laddr_index_hook is auto_unlink: if this extent is still indexed,
  // its destructor removes it from Cache's laddr index automatically.
  // 通过逻辑基类释放派生实例时一并销毁索引钩子。
  virtual ~LogicalCachedExtent() = default;

protected:

  // 派生类解释自身增量格式，统一的外层回调负责重算校验。
  virtual void apply_delta(const ceph::bufferlist &bl) = 0;

  virtual std::ostream &print_detail_l(std::ostream &out) const {
    return out;
  }

  // 逻辑区间可在增量提交后更新自身的内存状态。
  virtual void logical_on_delta_write() {}

  // 逻辑回调不依赖记录的物理基址，只转交提交事件。
  void on_delta_write(paddr_t record_block_offset) final {
    logical_on_delta_write();
  }

private:
  friend class Cache;

  // the logical address of the extent, and if shared,
  // it is the intermediate_base, see BtreeLBAMapping comments.
  // 共享映射采用中间基址，空值表示尚未建立逻辑身份。
  laddr_t laddr = L_ADDR_NULL;

  // whether the extent has been seen by users since OSD startup,
  // otherwise, an extent can still be alive if it's dirty or pinned by lru.
  //
  // user must initialize the logical extent upon the first access.
  // 标识启动后用户是否已访问，后台持有引用不会自动置位。
  bool seen_by_users = false;
};

// Cache's laddr index: laddr -> cached metadata extent, keyed by get_laddr().
// Intrusive and non-owning (holds no ref); extents self-unlink on destruction.
// Note: a fixed bucket array is supplied at construction (see Cache); the set
// does not rehash, so lookups degrade gracefully if it grows beyond capacity.
// 缓存按逻辑地址查元数据，固定桶数组由外部提供且集合不持有引用。
using laddr_extent_index_t = boost::intrusive::unordered_set<
  LogicalCachedExtent,
  boost::intrusive::member_hook<
    LogicalCachedExtent,
    LogicalCachedExtent::laddr_index_hook_t,
    &LogicalCachedExtent::laddr_index_hook>,
  boost::intrusive::key_of_value<LogicalCachedExtent::laddr_index_key_of>,
  // 自动摘链无需更新独立计数，桶数须为二的幂。
  boost::intrusive::constant_time_size<false>,
  boost::intrusive::power_2_buckets<true>>;

// 通过强引用跨异步步骤保持逻辑实例存活。
using LogicalCachedExtentRef = TCachedExtentRef<LogicalCachedExtent>;
// 逻辑集合按逻辑起点排序，允许直接传入地址查找。
struct ref_laddr_cmp {
  // 开启地址与强引用之间的异构比较。
  using is_transparent = laddr_t;
  // 两个引用即使物理位置不同，也只比较逻辑起点。
  bool operator()(const LogicalCachedExtentRef &lhs,
		  const LogicalCachedExtentRef &rhs) const {
    return lhs->get_laddr() < rhs->get_laddr();
  }
  // 用查询地址与右侧实例的逻辑键比较。
  bool operator()(const laddr_t &lhs,
		  const LogicalCachedExtentRef &rhs) const {
    return lhs < rhs->get_laddr();
  }
  // 反向比较与正向比较共同确定逻辑键是否等价。
  bool operator()(const LogicalCachedExtentRef &lhs,
		  const laddr_t &rhs) const {
    return lhs->get_laddr() < rhs;
  }
};


// 以逻辑地址去重并持有区间强引用。
using lextent_set_t = addr_extent_set_base_t<
  laddr_t,
  LogicalCachedExtentRef,
  ref_laddr_cmp
  >;

// 按顺序保存逻辑地址和指定派生类型的引用。
template <typename T>
using lextent_list_t = addr_extent_list_base_t<
  laddr_t, TCachedExtentRef<T>>;

} // namespace crimson::os::seastore

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::os::seastore::CachedExtent> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::CachedExtent::viewable_state_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::LogicalCachedExtent> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::extent_pin_state_t> : fmt::ostream_formatter {};
#endif