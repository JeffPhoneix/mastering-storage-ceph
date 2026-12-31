// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <chrono>
#include <iostream>
#include <memory_resource>
#include <optional>
#include <vector>

#include <boost/intrusive/list.hpp>

#include <seastar/core/semaphore.hh>

#include "crimson/common/log.h"
#include "crimson/os/seastore/backref_entry.h"
#include "crimson/os/seastore/cached_extent.h"
#include "crimson/os/seastore/logging.h"
#include "crimson/os/seastore/ordering_handle.h"
#include "crimson/os/seastore/root_block.h"
#include "crimson/os/seastore/seastore_types.h"

namespace crimson::os::seastore {

// 事务向 SeaStore 开放内部状态，具体缓存操作由 Cache 协调。
class SeaStore;

// 同时累计处理次数和字节总量，供缓存汇总一次事务的工作量。
struct io_stat_t {
  // 每次登记一个区间，即使长度为零也算一次。
  uint64_t num = 0;
  // 各次登记的长度之和，单位为字节。
  uint64_t bytes = 0;

  // 两项都为零才说明没有留下计数。
  bool is_clear() const {
    return (num == 0 && bytes == 0);
  }

  // 按单次区间长度同时更新次数和字节数。
  void increment(uint64_t _bytes) {
    ++num;
    bytes += _bytes;
  }

  // 合并整批统计时保留原批次的次数，不能只按一次计。
  void increment_stat(const io_stat_t& stat) {
    num += stat.num;
    bytes += stat.bytes;
  }
};
inline std::ostream& operator<<(std::ostream& out, const io_stat_t& stat) {
  return out << stat.num << "(" << stat.bytes << "B)";
}

// 按重写前是否已有脏数据分组，供回收等路径汇总重写代价。
struct rewrite_stats_t {
  // 包括干净区间及本次才首次修改到版本一的区间。
  uint64_t num_n_dirty = 0;
  // 统计稳定脏区间及已有修改历史的重写。
  uint64_t num_dirty = 0;
  // 只累加脏组的版本号，作为平均版本的分子。
  uint64_t dirty_version = 0;

  // 是否发生重写取决于两组次数，无需检查版本和。
  bool is_clear() const {
    return (num_n_dirty == 0 && num_dirty == 0);
  }

  // 合并两组得到已记账的重写总次数。
  uint64_t get_num_rewrites() const {
    return num_n_dirty + num_dirty;
  }

  // 调用方需确保脏组非空，转成浮点数以保留小数部分。
  double get_avg_version() const {
    return static_cast<double>(dirty_version)/num_dirty;
  }

  // 原先没有脏版本时只计一次，不计入版本和。
  void account_n_dirty() {
    ++num_n_dirty;
  }

  // 按重写时看到的版本登记一份脏样本。
  void account_dirty(extent_version_t v) {
    ++num_dirty;
    dirty_version += v;
  }

  // 汇总多笔事务时累加版本总和与样本数，以便按次数加权。
  void add(const rewrite_stats_t& o) {
    num_n_dirty += o.num_n_dirty;
    num_dirty += o.num_dirty;
    dirty_version += o.dirty_version;
  }

  // 从累计值扣除先前快照，各无符号分量都要求当前值不小于快照。
  void minus(const rewrite_stats_t& o) {
    num_n_dirty -= o.num_n_dirty;
    num_dirty -= o.num_dirty;
    dirty_version -= o.dirty_version;
  }
};

// 记录 LBA 游标刷新时能否沿用原叶节点及其槽位。
struct btree_cursor_stats_t {
  // 包括检查后发现无需重新定位的刷新。
  uint64_t num_refresh_parent_total = 0;
  // 原叶已失效，需要从树上按逻辑地址重新查找。
  uint64_t num_refresh_invalid_parent = 0;
  // 原叶仍有效，但当前事务要切换到另一个可见版本。
  uint64_t num_refresh_unviewable_parent = 0;
  // 本事务的私有叶发生过修改，需要在叶内重新定位。
  uint64_t num_refresh_modified_viewable_parent = 0;

  // Cache 准备日志记录时按项累加本事务的统计，保留来源值。
  void apply(btree_cursor_stats_t &stats) {
    num_refresh_parent_total +=
      stats.num_refresh_parent_total;
    num_refresh_invalid_parent +=
      stats.num_refresh_invalid_parent;
    num_refresh_unviewable_parent +=
      stats.num_refresh_unviewable_parent;
    num_refresh_modified_viewable_parent +=
      stats.num_refresh_modified_viewable_parent;
  }
};

// 一次事务持有私有修改、待校验的读引用及提交所需的区间清单，引用计数限于分片内使用。
/**
 * Transaction
 *
 * Representation of in-progress mutation. Used exclusively through Cache methods.
 *
 * Transaction log levels:
 * seastore_t
 * - DEBUG: transaction create, conflict, commit events
 * - TRACE: DEBUG details
 * - seastore_cache logs
 */
class Transaction : public boost::intrusive_ref_counter<
  Transaction, boost::thread_unsafe_counter> {
public:
  // 异步操作可持有侵入式引用，直到最后一个使用者退出。
  using Ref = boost::intrusive_ptr<Transaction>;
  // Cache 在事务销毁时借用仍完整的事务做收尾统计。
  using on_destruct_func_t = std::function<void(Transaction&)>;
  // 区分事务内可见、尚未涉及和已撤销三种结果。
  enum class get_extent_ret {
    // 写集合中有当前事务应使用的实例。
    PRESENT,
    // 两个集合都未命中，调用方可继续查共享缓存。
    ABSENT,
    // 旧实例已被本事务退役，不能再按普通缺失取回。
    RETIRED
  };
  // 按物理地址或特殊根地址查询，允许只问状态而不取引用。
  get_extent_ret get_extent(paddr_t addr, CachedExtentRef *out) {
    assert(addr.is_real_location() || addr.is_root());
    // 统一由内部查询决定写入和退役同时命中时的优先级。
    auto [result, ext] = do_get_extent(addr);
    // 只有命中且提供输出位置才覆盖它，其他结果保留调用方原值。
    if (out && result == get_extent_ret::PRESENT) {
      *out = ext;
    }
    return result;
  }

  // 未在事务中找到的旧块须有绝对地址，才能沿用退役流程。
  void add_absent_to_retired_set(CachedExtentRef ref) {
    assert(ref->get_paddr().is_absolute());
    // 复用已有实例的状态判断与按地址去重规则。
    add_present_to_retired_set(ref);
  }

  // 按区间在本事务中的状态决定撤销私有写入还是登记旧块退役。
  void add_present_to_retired_set(CachedExtentRef ref) {
    // 只允许非弱事务操作有实际位置的区间。
    assert(ref->get_paddr().is_real_location());
    assert(!is_weak());
#ifndef NDEBUG
    auto [result, ext] = do_get_extent(ref->get_paddr());
    if (ref->is_stable()) {
      // no read set: a stable extent is absent, or already retired
      assert(result != get_extent_ret::PRESENT);
    } else {
      assert(result == get_extent_ret::PRESENT);
      assert(ext == ref);
    }
#endif
    // 对已有磁盘内容建立的事务内实例，无论是否又被修改，都撤销这次登记。
    if (ref->is_exist_clean() ||
	ref->is_exist_mutation_pending()) {
      // 失效前按当前状态扣减，失效后就无法区分原类别。
      existing_block_stats.dec(ref);
      // 使已持有的私有引用失效，再从地址索引摘除。
      ref->set_invalid(*this);
      write_set.erase(*ref);
    // 本次新建后又删除的块没有旧版本需要退役。
    } else if (ref->is_initial_pending()) {
      // 保留清单中的失效项供提交阶段过滤，后续查找不再命中它。
      ref->set_invalid(*this);
      write_set.erase(*ref);
    // 修改副本又被删除时，真正需要退役的是它替代的旧实例。
    } else if (ref->is_mutation_pending()) {
      // 先撤销私有副本，避免同址查询仍优先返回它。
      ref->set_invalid(*this);
      write_set.erase(*ref);
      // 普通修改必须能找到修改前的实例。
      assert(ref->prior_instance);
      // 先让退役集合持有旧实例，再断开副本对它的引用。
      retired_set.emplace(ref->prior_instance, *this);
      ref->reset_prior_instance();
    } else {
      // 其余路径只接收已有绝对地址的稳定块。
      ceph_assert(ref->is_stable());
      ceph_assert(ref->get_paddr().is_absolute());
      // XXX: prevent double retire -- retired_set.count(ref->get_paddr()) == 0
      // If it's already in the set, insert here will be a noop,
      // which is what we want.
      // 同址重复登记不增加条目，空间释放记账留给提交完成阶段。
      retired_set.emplace(ref, *this);
    }
  }

  // Cache 用这两个结果分别决定是否触碰缓存和是否在等待后补记访问。
  struct maybe_add_readset_ret {
    // 本次是否按首次访问处理，并不保证读引用数组新增了一项。
    bool added = false;
    // 绝对地址已确定时无需等待地址解析，弱事务返回的占位值无业务含义。
    bool is_paddr_known = true;
  };
  // Reports whether this is the first access to the extent by this
  // transaction, which is when the caller touches the LRU. Each extent
  // remembers the last writer that accessed it: there is one writer at a
  // time, so for writers this is exact. READ transactions never stamp
  // (concurrent readers would overwrite each other on the hot shared
  // extents), so each of their accesses counts as a first one.
  // 检查稳定块的访问标记，让单写者去重与并发读者校验各自独立。
  maybe_add_readset_ret maybe_add_to_read_set(CachedExtentRef ref) {
    assert(ref->is_stable());
    // 仍在等待日志定位的稳定块可以暂用记录相对地址。
    assert(ref->get_paddr().is_absolute()
           || ref->get_paddr().is_record_relative());
    // 弱读不参与校验，也不触发本次首次访问记账。
    if (is_weak()) {
      return {false, true /* meaningless */};
    }
    // 把地址是否已经确定带回 Cache，供等待 I/O 后的回调使用。
    bool is_paddr_known = ref->get_paddr().is_absolute();
    // 单写者可以独占最近访问标记，并发读者不能相互覆盖该标记。
    if (src != src_t::READ) {
      // 同一写事务再次命中时跳过重复触碰，仍返回地址状态。
      if (ref->last_access_trans_id == trans_id) {
        return {false, is_paddr_known};
      }
      // 首次命中后用事务编号标记这个实例。
      ref->last_access_trans_id = trans_id;
    }
    // 普通读者把本次所见实例交给后续失效检查。
    reader_track(std::move(ref));
    return {true, is_paddr_known};
  }

  // 对调用方已确定要登记的访问，直接更新写者标记或跟踪读引用。
  void add_to_read_set(CachedExtentRef ref) {
    // 只有写路径才改动共享实例上的最近访问编号。
    if (src != src_t::READ) {
      ref->last_access_trans_id = trans_id;
    }
    // 读路径是否保留引用仍由校验资格决定。
    reader_track(std::move(ref));
  }
  // 地址原先未定时，Cache 等待 I/O 后再次跟踪，期间可能已访问其他块。
  void maybe_add_to_read_set_step_2(CachedExtentRef ref) {
    reader_track(std::move(ref));
  }

  /**
   * Reader validation
   *
   * READ transactions run concurrently with the writer. A reader remembers
   * the extents it accessed and is stale once one got invalidated, then it
   * is interrupted at its next continuation and retried by repeat_eagain.
   * Cache's invalidation epoch avoids rescanning until something was
   * invalidated. Weak transactions are not validated.
   */
  // 只有非弱 READ 会因并发写入使已读版本失效而重试。
  bool is_validated_reader() const {
    return src == src_t::READ && !weak;
  }

  // 返回保留的引用条数，非连续重复访问可能计入多次。
  std::size_t get_num_reader_extents() const {
    return reader_extents.size();
  }

  // 在可中断的后续回调执行前检查本次读取是否已混入失效版本。
  bool is_reader_stale() {
    // 不校验的事务或尚未绑定缓存失效计数的事务直接放行。
    if (!is_validated_reader() || !invalidation_epoch) {
      return false;
    }
    // 一旦发现旧视图就持续报告冲突，不能靠下一次检查恢复。
    if (reader_stale) {
      return true;
    }
    // 缓存自上次检查以来没有新失效事件，跳过整表扫描。
    if (*invalidation_epoch == reader_checked_epoch) {
      return false;
    }
    // 记录本轮检查的代次，其他区间失效也会触发这次扫描。
    reader_checked_epoch = *invalidation_epoch;
    // 只检查这个读者实际保留的实例，代次变化本身不足以判定冲突。
    for (auto &e : reader_extents) {
      // 任一已读实例失效就否定整次读取，余下引用无需再查。
      if (!e->is_valid()) {
        // 记住冲突，防止相同代次下的快速返回掩盖它。
        reader_stale = true;
        return true;
      }
    }
    // 本轮失效未波及读集合，允许继续执行。
    return false;
  }

  // Cache 创建事务时提供由它维护的失效计数，寿命需覆盖事务。
  void set_invalidation_epoch(const uint64_t *epoch) {
    invalidation_epoch = epoch;
    // 从创建时的代次开始比较，无须追查更早的失效。
    reader_checked_epoch = *epoch;
  }

  // 依据地址形式和区间来源选择持有引用的清单，再统一加入写索引。
  void add_fresh_extent(
    CachedExtentRef ref) {
    // 新登记的区间须已有可索引的位置，弱读不能创建它。
    assert(ref->get_paddr().is_real_location());
    ceph_assert(!is_weak());
    // 复用磁盘已有内容时单独计数，不占新块的字节预算。
    if (ref->is_exist_clean()) {
      existing_block_stats.inc(ref);
      // 保留实例供准备记录时安装到缓存或跳过已撤销的映射。
      existing_block_list.push_back(ref);
    // 延迟分配的逻辑块先在事务内占用一段临时地址。
    } else if (ref->get_paddr().is_delayed()) {
      // 初始占位地址必须从零开始，后续还要更新逻辑映射。
      assert(ref->get_paddr() == make_delayed_temp_paddr(0));
      assert(ref->is_logical());
      // 以当前临时字节偏移区分尚未获得最终位置的块。
      ref->set_paddr(make_delayed_temp_paddr(delayed_temp_offset));
      // 按块长推进，避免下一块与本块的临时范围重叠。
      delayed_temp_offset += ref->get_length();
      // 放置策略稍后才决定随日志写入还是写到日志外。
      delayed_alloc_list.emplace_back(ref);
      // 在分流之前计入新块总量，改址时不重复累计。
      fresh_block_stats.increment(ref->get_length());
    // 随机块设备已给出绝对地址，保留预分配记录以便检查失效项。
    } else if (ref->get_paddr().is_absolute_random_block()) {
      pre_alloc_list.emplace_back(ref);
      // 预分配只确定了位置，数据仍占用本次新写预算。
      fresh_block_stats.increment(ref->get_length());
    // 下一分支处理内联块，生产路径会把零占位地址改成当前记录内偏移。
    } else {
#ifdef UNIT_TESTS_BUILT
      if (likely(ref->get_paddr() == make_record_relative_paddr(0))) {
	ref->set_paddr(make_record_relative_paddr(offset));
      } else {
	ceph_assert(ref->get_paddr().is_fake());
      }
#else
      assert(ref->get_paddr() == make_record_relative_paddr(0));
      ref->set_paddr(make_record_relative_paddr(offset));
#endif
      // 按字节预留记录内空间，后续内联块接在本块之后。
      offset += ref->get_length();
      // 将引用交给日志组装路径，并累计新块长度。
      inline_block_list.push_back(ref);
      fresh_block_stats.increment(ref->get_length());
    }
    // 等地址确定到可区分各块后再建立索引。
    write_set.insert(*ref);
    // 反向引用树合并时用新节点数乘节点大小判断是否还可继续。
    if (is_backref_node(ref->get_type()))
      fresh_backref_extents++;
  }

  // 返回累计新建的反向引用节点数，未按有效性重新过滤。
  uint64_t get_num_fresh_backref() const {
    return fresh_backref_extents;
  }

  // 将延迟块改为随日志写入，记录内偏移必须接续已有内联块。
  void mark_delayed_extent_inline(CachedExtentRef& ref) {
    // 物理地址是索引键，改址前必须先摘除旧键。
    write_set.erase(*ref);
    // 只转换仍使用临时地址的块。
    assert(ref->get_paddr().is_delayed());
    // 设置记录相对地址，并要求同步更新所关联的映射。
    ref->set_paddr(make_record_relative_paddr(offset),
                   /* need_update_mapping: */ true);
    // 为下一个内联块推进字节偏移并保留本块引用。
    offset += ref->get_length();
    inline_block_list.push_back(ref);
    // 按新地址恢复事务内查找。
    write_set.insert(*ref);
  }

  // 选择日志外写入时先登记引用，写入位置稍后由分配路径回填。
  void mark_delayed_extent_ool(CachedExtentRef& ref) {
    // 此时地址应仍为临时值，不能按已分配块重复登记。
    assert(ref->get_paddr().is_delayed());
    ool_block_list.push_back(ref);
  }

  // 日志外写入取得最终位置后，把逻辑块从临时键迁到绝对键。
  void update_delayed_ool_extent_addr(LogicalCachedExtentRef& ref,
                                      paddr_t final_addr) {
    // 校验转换方向，避免用另一个临时地址结束分配。
    assert(ref->get_paddr().is_delayed());
    assert(final_addr.is_absolute());
    // 旧键摘除后才能改动物理地址并通知映射更新。
    write_set.erase(*ref);
    ref->set_paddr(final_addr, /* need_update_mapping: */ true);
    // 后续查找使用最终地址。
    write_set.insert(*ref);
  }

  // 已预分配的块直接沿用绝对地址进入日志外清单。
  void mark_allocated_extent_ool(CachedExtentRef& ref) {
    assert(ref->get_paddr().is_absolute());
    ool_block_list.push_back(ref);
  }

  // 随机块原地重写复用旧位置，提交时与新分配块分开收尾。
  void mark_inplace_rewrite_extent_ool(LogicalCachedExtentRef ref) {
    assert(ref->get_paddr().is_absolute_random_block());
    inplace_ool_block_list.push_back(ref);
  }

  // 先收集可在原址写回的脏逻辑块，等待提交前统一筛选。
  void add_inplace_rewrite_extent(CachedExtentRef ref) {
   // 只有可写事务能登记非空的随机块设备实例。
   ceph_assert(!is_weak());
   ceph_assert(ref);
   ceph_assert(ref->get_paddr().is_absolute_random_block());
   // 这里要求稳定脏块，不能把本次新建块当作原地重写。
   assert(ref->state == CachedExtent::extent_state_t::DIRTY);
   // 保留逻辑类型的强引用，稍后与有效预分配块一起派发。
   pre_inplace_rewrite_list.emplace_back(ref->cast<LogicalCachedExtent>());
  }

  // 收集需要生成增量的修改实例，并确保事务能查到该版本。
  void add_mutated_extent(CachedExtentRef ref) {
    // 修改对象须有绝对地址或为特殊根块，弱事务无权修改。
    ceph_assert(!is_weak());
    assert(ref->get_paddr().is_absolute() ||
           ref->get_paddr().is_root());
    // 清单保留引用，准备记录时再过滤已失效的修改。
    mutated_block_list.push_back(ref);
    // 普通写时复制产生的新实例需要单独建立索引。
    if (ref->is_mutation_pending()) {
      write_set.insert(*ref);
    } else {
      // 已有磁盘块的映射在首次登记时已经入索引，不能再插一次。
      assert(ref->is_exist_mutation_pending());
      // already added as fresh extent in write_set
      assert(write_set.exists(*ref));
    }
  }

  // 取走仍有效的延迟块，供放置管理器一次性分流。
  std::vector<CachedExtentRef> get_delayed_alloc_list() {
    std::vector<CachedExtentRef> ret;
    // 按未过滤数量预留容量，逐项移交引用。
    ret.reserve(delayed_alloc_list.size());
    for (auto& extent : delayed_alloc_list) {
      // delayed extents may be invalidated
      // 只移动有效引用，避免为本事务已删除的块分配位置。
      if (extent->is_valid()) {
        ret.push_back(std::move(extent));
      } else {
        // 被跳过的项仍计入延迟分配失效数。
        ++num_delayed_invalid_extents;
      }
    }
    // 清空来源并释放未移交的失效引用。
    delayed_alloc_list.clear();
    return ret;
  }

  // 合并有效预分配块和原地重写块，原清单留给提交收尾。
  std::vector<CachedExtentRef> get_valid_pre_alloc_list() {
    std::vector<CachedExtentRef> ret;
    // 两组数量之和是本轮派发上限。
    ret.reserve(pre_alloc_list.size() + pre_inplace_rewrite_list.size());
    // 失效数按本轮扫描累计，不能重复计算已发现的失效块。
    assert(num_allocated_invalid_extents == 0);
    // 先筛选占用了新物理空间的块。
    for (auto& extent : pre_alloc_list) {
      if (extent->is_valid()) {
	// 复制引用以保留原列表，提交完成还要检查无效预分配。
	ret.push_back(extent);
      } else {
	// 只为需返还预分配空间的失效块计数。
	++num_allocated_invalid_extents;
      }
    }
    // 再筛选复用原位置的脏块，失效时没有新增分配需要扣回。
    for (auto& extent : pre_inplace_rewrite_list) {
      if (extent->is_valid()) {
	ret.push_back(extent);
      }
    }
    return ret;
  }

  // 放置管理器借用内联清单估算日志用量，不移走引用。
  const auto &get_inline_block_list() {
    return inline_block_list;
  }

  // 判断指定稳定区间是否整块退役，单纯地址重叠不算命中。
  bool is_stable_extent_retired(paddr_t paddr, extent_len_t len) {
    assert(paddr.is_absolute());
    // 在按地址排序的集合中寻找起点不小于目标的首项。
    auto iter = retired_set.lower_bound(paddr);
    // 已越过最后一个起点，目标未登记。
    if (iter == retired_set.end()) {
      return false;
    }
    auto &extent = iter->extent;
    // 候选起点更大时，目标也不在集合中。
    if (extent->get_paddr() != paddr) {
      return false;
    } else {
      // 同一起点应对应相同字节长度，调用方须传入完整块范围。
      assert(len == extent->get_length());
      return true;
    }
  }

  // 将旧范围内的待修改实例平移至新绝对地址，保留各自相对位置。
  void maybe_update_pending_paddr(
    const paddr_t &old_paddr,
    const paddr_t &new_paddr,
    extent_len_t len) {
    assert(new_paddr.is_absolute());

    // 先收集指针再改索引，避免边遍历边改变地址顺序。
    std::vector<CachedExtent*> exts;
    // 按旧起点与字节长度枚举写集合中的重叠项。
    for (auto [bottom, top] = write_set.get_overlap(old_paddr, len);
         bottom != top;
         bottom++) {
      auto &mextent = *bottom;
      // 跳过初始写入的块，它们的位置由新块放置路径决定。
      if (mextent.is_initial_pending()) {
        continue;
      }
      // 暂存待迁移实例，引用仍由事务清单持有。
      exts.emplace_back(&mextent);
    }
    // 逐个摘除旧键，计算块在原范围中的字节偏移。
    for (auto i : exts) {
      auto &mextent = *i;
      write_set.erase(mextent);
      extent_len_t off = 0;
      // 分段地址只有在同一段内才可直接相减。
      if (old_paddr.is_absolute_segmented()) {
        assert(mextent.get_paddr().as_seg_paddr().get_segment_id() ==
          old_paddr.as_seg_paddr().get_segment_id());
        // 检查首尾均落在旧范围内，防止仅部分重叠的块被整体迁移。
        assert(mextent.get_paddr().as_seg_paddr().get_segment_off() >=
          old_paddr.as_seg_paddr().get_segment_off());
        assert(mextent.get_paddr().as_seg_paddr().get_segment_off()
                + mextent.get_length() <=
          old_paddr.as_seg_paddr().get_segment_off() + len);
        // 用段内偏移之差保留子区间位置。
        off = mextent.get_paddr().as_seg_paddr().get_segment_off() -
          old_paddr.as_seg_paddr().get_segment_off();
      } else {
        // 随机块地址改用设备内字节偏移计算相对位置。
        assert(mextent.get_paddr().is_absolute_random_block());
        off = mextent.get_paddr().as_blk_paddr().get_device_off() -
          old_paddr.as_blk_paddr().get_device_off();
      }
      // 将偏移加到新起点，再用更新后的地址重建索引。
      mextent.set_paddr(new_paddr + off);
      write_set.insert(mextent);
    }
  }
  // 对已分流的新块先遍历日志外清单，再遍历内联清单，有效性由回调检查。
  template <typename F>
  auto for_each_finalized_fresh_block(F &&f) const {
    std::for_each(ool_block_list.begin(), ool_block_list.end(), f);
    std::for_each(inline_block_list.begin(), inline_block_list.end(), f);
  }

  // 遍历复用磁盘内容的实例，调用方自行区分失效与仍有效的项。
  template <typename F>
  auto for_each_existing_block(F &&f) {
    std::for_each(existing_block_list.begin(), existing_block_list.end(), f);
  }

  // 向回调提供受影响的旧实例，包括退役块和普通修改的前身。
  template <typename F>
  void for_each_mutated_extent(F &&f) {
    // 退役集合直接保存旧版本，逐项解引用交给回调。
    std::for_each(
      retired_set.begin(),
      retired_set.end(),
      [&f](auto &link) {
        std::invoke(f, *link.extent);
      });
    // 修改清单保存的是新版本，需回溯到对应的旧版本。
    std::for_each(
      mutated_block_list.begin(),
      mutated_block_list.end(),
      [&f](auto &e) {
        // 已撤销的修改及复用磁盘内容的修改不走普通副本回溯。
        if (!e->is_valid() ||
            e->is_exist_mutation_pending()) {
          return;
        }
        // 仅对剩余修改调用一次回调，传入被替换的实例。
        std::invoke(f, *e->get_prior_instance());
      });
  }

  // 返回登记时累计的新块数量和字节数，包含之后失效的块。
  const io_stat_t& get_fresh_block_stats() const {
    return fresh_block_stats;
  }

  // 事务来源区分前台读写及回收、迁移等后台工作。
  using src_t = transaction_type_t;
  // 放置、提交及冲突检查均按创建时的来源选择路径。
  src_t get_src() const {
    return src;
  }

  // 弱事务只读且不跟踪并发失效。
  bool is_weak() const {
    return weak;
  }

  // 各阶段按单调时钟的原生时长累加，展示时才换算为毫秒。
  // Time spent in each sub-phase of submit_transaction, accumulated across retries
  struct phase_durations_t {
    // 记录提交进入预留阶段及该阶段内的空间预留耗时。
    std::chrono::steady_clock::duration reserve{0};         // enter reserve + epm reserve
    // 合并延迟块与预分配块两轮日志外写入耗时。
    std::chrono::steady_clock::duration ool_write{0};       // delayed + preallocated OOL writes
    // 统计提交过程中更新逻辑到物理地址映射的耗时。
    std::chrono::steady_clock::duration lba_update{0};      // update_lba_mappings
    // 单独统计排队进入准备阶段的耗时。
    std::chrono::steady_clock::duration prepare_enter{0};   // enter(prepare) pipeline stage
    // 统计缓存组织日志记录的耗时。
    std::chrono::steady_clock::duration prepare_record{0};  // prepare_record
    // 统计等待日志提交返回的耗时，不含其后完成排序句柄的等待。
    std::chrono::steady_clock::duration journal{0};         // journal->submit_record (post-lock)
  };
  // 提交路径按阶段累加，SeaStore 在提交返回后读取。
  phase_durations_t &get_phase_durations() {
    return phase_durations;
  }

  // 提交各阶段共用同一排序句柄，和分片写许可分开管理。
  auto &get_handle() {
    return handle;
  }

  // 接收 Cache 分配的事务编号、访问策略和析构回调，接管排序句柄。
  Transaction(
    OrderingHandle &&handle,
    bool weak,
    src_t src,
    on_destruct_func_t&& f,
    transaction_id_t trans_id,
    cache_hint_t cache_hint
  ) : weak(weak),
      // 句柄随事务存活，析构时负责退出尚占用的阶段。
      handle(std::move(handle)),
      // 保存回调供最后一个事务引用释放时调用。
      on_destruct(std::move(f)),
      src(src),
      trans_id(trans_id),
      cache_hint(cache_hint)
  {}

  // 放弃仍留在写索引中的私有版本，已准备记录的事务此时索引为空。
  void invalidate_clear_write_set() {
    // 在解除索引前逐项通知实例失效，其他持有者仍可能有引用。
    for (auto &&i: write_set) {
      i.set_invalid(*this);
    }
    // 全部标记后再清空不持有引用的索引。
    write_set.clear();
  }

  // 最后一个引用释放时，先退出排序阶段再清理事务私有状态。
  ~Transaction() {
    // 让后续操作不再等待本事务占用的流水线阶段。
    get_handle().exit();
    // 此时读引用和统计仍在，Cache 可检查读者是否过期。
    on_destruct(*this);
    // 使未移交给提交路径的私有修改失效。
    invalidate_clear_write_set();
    // 在区间清单析构前销毁依附于本事务的树节点视图。
    views.clear();
  }

  // 允许存储层和冲突条件访问事务内部状态。
  friend class crimson::os::seastore::SeaStore;
  friend class TransactionConflictCondition;

  // 写路径按设备归类的非冷层命中次数。
  uint64_t write_hit_hot = 0;
  // 写路径落在冷设备的命中次数。
  uint64_t write_hit_cold = 0;
  // 读路径按设备归类的非冷层命中次数。
  uint64_t read_hit_hot = 0;
  // 读路径落在冷设备的命中次数。
  uint64_t read_hit_cold = 0;

  // 各棵树独立累计结构变更与查找成本，未登记的分量保持为零。
  struct tree_stats_t {
    // 记录树深度，零也可能表示该树不采集深度。
    uint64_t depth = 0;
    // 本事务向该树插入条目的次数。
    uint64_t num_inserts = 0;
    // 删除树条目的次数，与释放节点数分开记录。
    uint64_t num_erases = 0;
    // 对已有条目的更新次数。
    uint64_t num_updates = 0;
    // 树占用的区间数净变化，节点减少时可为负。
    int64_t extents_num_delta = 0;
    // 发起树查找的次数。
    uint64_t lookup_count = 0;
    // 累计查找访问的节点数，一次查找可能经过多层。
    uint64_t nodes_visited = 0;
    // 分阶段树查找中实际发生的字符串比较次数。
    uint64_t string_cmp_count = 0;

    // 深度、修改量和查找开销都为零才视作未记账。
    bool is_clear() const {
      return (depth == 0 &&
              num_inserts == 0 &&
              num_erases == 0 &&
              num_updates == 0 &&
	      extents_num_delta == 0 &&
              lookup_count == 0 &&
              nodes_visited == 0 &&
              string_cmp_count == 0);
    }
  };
  // 供对象元数据树登记查找和结构变更。
  tree_stats_t& get_onode_tree_stats() {
    return onode_tree_stats;
  }
  // 单独汇总对象键值树的操作，不合并各对象的树深度。
  tree_stats_t& get_omap_tree_stats() {
    return omap_tree_stats;
  }
  // 供逻辑地址映射树登记本事务的操作。
  tree_stats_t& get_lba_tree_stats() {
    return lba_tree_stats;
  }
  // 供反向引用树独立登记更新与空间变化。
  tree_stats_t& get_backref_tree_stats() {
    return backref_tree_stats;
  }

  // 日志外写入分别统计数据区间、记录元数据和写记录数。
  struct ool_write_stats_t {
    // 累计写出的数据区间个数及其总字节数。
    io_stat_t extents;
    // 记录头等元数据的原始字节数，独立于数据载荷。
    uint64_t md_bytes = 0;
    // 一条写记录可以容纳多个区间，记录数单独累计。
    uint64_t num_records = 0;

    // 只返回区间数据字节数，排除记录元数据。
    uint64_t get_data_bytes() const {
      return extents.bytes;
    }

    // 同时检查载荷和记录开销，防止遗漏只有元数据的记账。
    bool is_clear() const {
      return (extents.is_clear() &&
              md_bytes == 0 &&
              num_records == 0);
    }
  };
  // 放置管理器在写日志外记录时更新这份事务统计。
  ool_write_stats_t& get_ool_write_stats() {
    return ool_write_stats;
  }
  // 供重写路径按旧版本状态登记，提交时并入对应来源的统计。
  rewrite_stats_t& get_rewrite_stats() {
    return rewrite_stats;
  }

  // 复用已有磁盘内容的块单独记账，避免与新分配块混算。
  struct existing_block_stats_t {
    // 登记后尚未扣除的已有块数量。
    uint64_t valid_num = 0;
    // 以已有干净块状态登记和扣减的计数。
    uint64_t clean_num = 0;
    // 以已有待修改块状态登记和扣减的计数。
    uint64_t mutated_num = 0;
    // 增加总数，再按调用时的实例状态选择分类。
    void inc(const CachedExtentRef &ref) {
      valid_num++;
      // 干净实例归入无需提交修改增量的一组。
      if (ref->is_exist_clean()) {
	clean_num++;
      } else {
	// 其余按已有块的修改记账。
	mutated_num++;
      }
    }
    // 撤销已有块时按失效前的状态扣回对应计数。
    void dec(const CachedExtentRef &ref) {
      valid_num--;
      // 干净块撤销只扣干净组及总数。
      if (ref->is_exist_clean()) {
	clean_num--;
      } else {
	// 已修改块撤销从修改组扣除，要求已有相应计数。
	mutated_num--;
      }
    }
  };
  // 返回本事务的分类统计，准备记录时另按实例状态处理各块。
  existing_block_stats_t& get_existing_block_stats() {
    return existing_block_stats;
  }

  // 返回 Cache 分配的编号，供写许可归属和实例访问去重使用。
  transaction_id_t get_trans_id() const {
    return trans_id;
  }

  // 事务独占每个派生视图的生存期，外部只借用对象。
  using view_ref = std::unique_ptr<trans_spec_view_t>;
  // 只接收事务视图基类的派生类型，原样转交构造参数。
  template <typename T, typename... Args,
	   std::enable_if_t<std::is_base_of_v<trans_spec_view_t, T>, int> = 0>
  T& add_transactional_view(Args&&... args) {
    // 用独占指针保存新视图，后续增加其他视图不移动该对象。
    auto &view = views.emplace_back(
      std::make_unique<T>(std::forward<Args>(args)...));
    // 返回具体派生类型的引用，使用期限受事务约束。
    return static_cast<T&>(*view);
  }

  // 借用完整预分配清单，包含派发时过滤掉的失效项。
  const auto& get_pre_alloc_list() {
    return pre_alloc_list;
  }

  // Cache 触碰区间时按此提示决定缓存访问策略。
  cache_hint_t get_cache_hint() const {
    return cache_hint;
  }

  // 只记录逻辑地址中的对象前缀，同一对象多次访问合并为一项。
  void touch_laddr_prefix(laddr_t laddr) {
    touched_prefix.insert(laddr.get_object_prefix());
  }

  // 日志提交回调在启用逻辑桶时遍历这些前缀，调整对象顺序。
  std::unordered_set<laddr_t> &get_touched_laddr_prefix() {
    return touched_prefix;
  }

  // LBA 游标刷新直接记入本事务，准备记录时再汇总。
  btree_cursor_stats_t cursor_stats;

  // 保存复制映射的目标位置和范围，源逻辑地址由外层表作键。
  struct lmapping_t {
    // 目标逻辑起点，空地址表示尚未指定。
    laddr_t dest = L_ADDR_NULL;
    // 被复制映射的字节长度。
    extent_len_t len = 0;
  };
  // 更新函数接收目标逻辑地址、新物理地址、字节长度及可选影子地址。
  using update_copied_lba_key_func_t =
    std::function<void (laddr_t, paddr_t,
                  extent_len_t, std::optional<paddr_t>)>;
  // LBA 管理器复制键时登记源到目标的关系，供后续按源键同步。
  void new_lba_key_copied(
    laddr_t src,
    laddr_t dest,
    extent_len_t len,
    update_copied_lba_key_func_t &&func) {
    // 按源键插入，重复源键保留首次登记的目标。
    copied_lba_keys.emplace(src, lmapping_t{dest, len});
    // 整张表共用首次设置的更新函数，后续登记不替换它。
    if (!update_copied_lba_key) {
      update_copied_lba_key = std::move(func);
    }
  }
  // 若给定源键有副本，则将新物理地址和影子地址传给目标更新函数。
  void maybe_sync_copied_lba_key(
    laddr_t laddr, paddr_t paddr, std::optional<paddr_t> shadow) {
    // 没有登记复制时直接返回，无需提供更新函数。
    if (likely(copied_lba_keys.empty())) {
      return;
    }
    // 非空复制表必须已关联更新函数。
    assert(update_copied_lba_key);
    auto it = copied_lba_keys.find(laddr);
    // 其他源键的地址变化与这些副本无关。
    if (it == copied_lba_keys.end()) {
      return;
    }
    // 用登记时保存的目标键和原映射长度限定更新范围。
    laddr_t key = it->second.dest;
    extent_len_t len = it->second.len;
    // 同步调用登记的函数，保留表项以便再次更新。
    update_copied_lba_key(key, paddr, len, shadow);
  }
  // 只取事务已持有的根块引用，尚未加载时可为空。
  RootBlockRef peek_root() {
    return root;
  }

  /*
   * omap_roots
   *
   * Roots of the omap and xattr trees that this transaction loaded or made,
   * by laddr. The OSD sends one store op for each xattr, and each op looks
   * up the same root again; this saves an LBA walk for each lookup after
   * the first. Cleared when the transaction is reset, like root.
   *
   * get_omap_root_view() returns this transaction's view of the stored
   * extent: the private copy after a change, or null if the root is no
   * longer valid (retired by this transaction, or invalidated by another
   * transaction's commit, which also invalidates the private copy). This
   * path has no interrupt point, so it checks is_valid() itself; on null
   * the caller walks the LBA tree. Never use the stored extent directly.
   */
  // 按逻辑地址找出本事务当前可见的对象键值树或扩展属性树根。
  CachedExtentRef get_omap_root_view(laddr_t laddr) {
    auto it = omap_roots.find(laddr);
    // 未缓存时返回空引用，由上层重新查逻辑地址树。
    if (it == omap_roots.end()) {
      return CachedExtentRef();
    }
    // 缓存的实例可能已有本事务的私有副本，必须先解析视图。
    auto view = it->second->maybe_get_transactional_view(*this);
    // 此处没有异步中断检查，缺失或失效的视图都不能复用。
    if (!view || !view->is_valid()) {
      // retired by this transaction or invalidated by another commit
      // 删除过期入口，避免后续查找反复使用同一失效根。
      omap_roots.erase(it);
      return CachedExtentRef();
    }
    // 为调用方持有有效视图，避免直接返回旧缓存实例。
    return CachedExtentRef(view);
  }
  // 以逻辑地址覆盖旧根，接管新加载或新建根的引用。
  void set_omap_root(laddr_t laddr, CachedExtentRef extent) {
    omap_roots[laddr] = std::move(extent);
  }
  // 根变更或移除时取消本地缓存，后续访问需重新解析。
  void drop_omap_root(laddr_t laddr) {
    omap_roots.erase(laddr);
  }
  // 返回缓存入口数，尚未检查的过期根也可能在内。
  size_t get_num_omap_roots() const {
    return omap_roots.size();
  }
private:
  // Cache 直接管理集合的提交移交，并在销毁时读取统计。
  friend class Cache;
  friend Ref make_test_transaction();

  // 为并发读者保留所见实例，直到事务结束都能校验其有效性。
  void reader_track(CachedExtentRef ref) {
    // 写者和弱读无需为失效扫描保留引用。
    if (!is_validated_reader()) {
      return;
    }
    // consecutive accesses to the same extent are common
    // 只消除相邻重复项，避免对整个读集合做去重查找。
    if (!reader_extents.empty() && reader_extents.back() == ref) {
      return;
    }
    // 保留强引用，即使共享缓存已替换该实例仍可检查旧版本。
    reader_extents.emplace_back(std::move(ref));
  }

  // 借用所属 Cache 的失效计数，空指针表示尚未绑定。
  const uint64_t *invalidation_epoch = nullptr;
  // 上一次确认或开始扫描时观察到的失效代次。
  uint64_t reader_checked_epoch = 0;
  // 首次发现失效后置位，在本事务剩余时间内保持为真。
  bool reader_stale = false;
  // Unbounded on purpose: it is limited by the working set of one client op.
  // Any cap would either restart long readers forever (the invalidation
  // epoch moves on every writer commit) or miss invalidations. See
  // Cache::LARGE_READER_EXTENTS, which only counts big readers.
  // 不能截断读引用，否则可能漏掉早先读过而随后失效的块。
  std::vector<CachedExtentRef> reader_extents;

  // 只查询事务私有状态，不在此触发磁盘读取。
  std::pair<get_extent_ret, CachedExtentRef> do_get_extent(paddr_t addr) {
    LOG_PREFIX(Transaction::do_get_extent);
    // it's possible that both write_set and retired_set contain
    // this addr at the same time when addr is absolute and the
    // corresponding extent is used to map existing extent on disk.
    // So search write_set first.
    // 同一绝对地址可同时有旧块退役和新映射，优先选写集合版本。
    if (auto iter = write_set.find_offset(addr);
	iter != write_set.end()) {
      // 把索引中的裸实例转成强引用交给调用方。
      auto ret = CachedExtentRef(&*iter);
      SUBTRACET(seastore_cache, "{} is present in write_set -- {}",
                *this, addr, *ret);
      // 失效项应已从写索引摘除。
      assert(ret->is_valid());
      return {get_extent_ret::PRESENT, ret};
    // 没有新版本覆盖时，退役标记阻止调用方重新读取旧块。
    } else if (retired_set.count(addr)) {
      return {get_extent_ret::RETIRED, nullptr};
    } else {
      // 事务内没有结论，允许调用方继续查找。
      return {get_extent_ret::ABSENT, nullptr};
    }
  }

  // 准备日志时接管待按提交序号归档的反向引用条目。
  void set_backref_entries(backref_entry_refs_t&& entries) {
    // 尚未移交的一批条目不能被覆盖。
    assert(backref_entries.empty());
    backref_entries = std::move(entries);
  }

  // 日志返回起始序号后，Cache 取走条目并按序号归档。
  backref_entry_refs_t move_backref_entries() {
    return std::move(backref_entries);
  }

  /**
   * If set, *this may not be used to perform writes.
   */
  // 创建时固定弱读属性，禁止登记写入并跳过读者校验。
  const bool weak;

  // 首次访问后持有事务所见的存储根块，与各对象的树根分开。
  RootBlockRef root;        ///< ref to root if read or written by transaction

  /// omap/xattr tree roots by laddr, see find_omap_root()
  // 按逻辑起点缓存对象树根的引用，读取时还须解析当前事务视图。
  std::unordered_map<laddr_t, CachedExtentRef> omap_roots;

  // 下一内联块相对日志记录数据区起点的字节偏移。
  device_off_t offset = 0; ///< relative offset of next block
  // 下一延迟块在事务临时地址空间中的字节偏移，独立于日志布局。
  device_off_t delayed_temp_offset = 0;

  // 累计新建反向引用节点数，用于限制一次合并的规模。
  uint64_t fresh_backref_extents = 0; // counter of new backref extents

  /**
   * write_set
   *
   * Contains a reference (without a refcount) to every extent mutated
   * as part of *this.  No contained extent may be referenced outside
   * of *this.  Every contained extent will be in one of inline_block_list,
   * ool_block_list or/and pre_alloc_list, mutated_block_list,
   * or delayed_alloc_list.
   */
  // 按物理位置索引私有实例，清空索引不会释放各清单持有的引用。
  ExtentIndex write_set;

  /**
   * lists of fresh blocks, holds refcounts, subset of write_set
   *
   * Backed by a small inline arena so that typical transactions
   * (fewer than ~200 total entries across all lists) never touch
   * the heap for list storage.  The monotonic_buffer_resource falls
   * back to upstream (new/delete) for very large transactions.
   */
  // 统计分流前全部新块，准备日志时用最终清单和失效数核对。
  io_stat_t fresh_block_stats;
  // 延迟分配前被撤销、未进入任何最终清单的块数。
  uint64_t num_delayed_invalid_extents = 0;
  // 已有预分配但派发时失效的块数，不含原地重写。
  uint64_t num_allocated_invalid_extents = 0;

  // 各清单共享4096 字节的初始存储，只存引用等容器元素。
  static constexpr std::size_t BLOCK_LIST_ARENA_BYTES = 4096;
  // 按最大基础对齐要求布置内嵌缓冲区，寿命覆盖下方内存资源。
  alignas(std::max_align_t)
    std::byte block_list_arena_[BLOCK_LIST_ARENA_BYTES];
  // 单调内存资源优先消耗内嵌空间，不足时向上游申请，随事务统一释放。
  std::pmr::monotonic_buffer_resource block_list_mr_{
    block_list_arena_, BLOCK_LIST_ARENA_BYTES};

  /// fresh blocks with delayed allocation,
  /// may become inline_block_list or ool_block_list below
  // 暂存未决定写入位置的新块，分流时移走有效引用并清空。
  std::pmr::vector<CachedExtentRef> delayed_alloc_list{&block_list_mr_};
  /// fresh blocks with pre-allocated addresses with RBM,
  /// should be released upon conflicts,
  /// will be added to ool_block_list below
  // 保留随机块预分配的原始清单，提交完成时返还其中失效块的空间。
  std::pmr::vector<CachedExtentRef> pre_alloc_list{&block_list_mr_};
  /// dirty blocks for inplace rewrite with RBM,
  /// will be added to inplace inplace_ool_block_list below
  // 保存拟在原址写回的脏逻辑块，派发前仍需检查是否有效。
  std::pmr::vector<LogicalCachedExtentRef>
    pre_inplace_rewrite_list{&block_list_mr_};

  /// fresh blocks that will be committed with inline journal record
  // 随日志记录写出的块在提交回调中按记录基址解析最终位置。
  std::pmr::vector<CachedExtentRef> inline_block_list{&block_list_mr_};
  /// fresh blocks that will be committed with out-of-line record
  // 日志外新块与内联新块一起参与提交完成处理。
  std::pmr::vector<CachedExtentRef> ool_block_list{&block_list_mr_};
  /// dirty blocks that will be committed out-of-line with inplace rewrite
  // 原地写回的脏块在准备记录时转为干净状态，不再等待新块定位。
  std::pmr::vector<LogicalCachedExtentRef>
    inplace_ool_block_list{&block_list_mr_};

  /// list of mutated blocks, holds refcounts, subset of write_set
  // 保留修改实例供生成增量，已撤销的项由准备路径跳过。
  std::pmr::vector<CachedExtentRef> mutated_block_list{&block_list_mr_};

  /// partial blocks of extents on disk, with data and refcounts
  // 持有复用磁盘内容的实例，修改后的实例还会出现在修改清单中。
  std::pmr::vector<CachedExtentRef> existing_block_list{&block_list_mr_};
  // 记录已有块登记与撤销时的分类数量。
  existing_block_stats_t existing_block_stats;

  // 保存树节点等组件附加的事务专属视图。
  std::list<view_ref> views;

  /**
   * retire_set
   *
   * Set of extents retired by *this.
   */
  // 以旧物理地址去重并保留退役实例，供提交回调登记空间释放。
  retired_extent_set_t retired_set;

  // 本事务触及的对象逻辑前缀集合，供逻辑桶调整访问顺序。
  std::unordered_set<laddr_t> touched_prefix;

  /// stats to collect when commit or invalidate
  // 对象元数据树的修改与查找开销。
  tree_stats_t onode_tree_stats;
  // 对象键值树的操作统计，汇总时不累计各树深度。
  tree_stats_t omap_tree_stats; // exclude omap tree depth
  // 逻辑地址映射树的结构与操作计数。
  tree_stats_t lba_tree_stats;
  // 物理地址反向引用树的结构与操作计数。
  tree_stats_t backref_tree_stats;
  // 日志外记录写入产生的数据与元数据开销。
  ool_write_stats_t ool_write_stats;
  // 按旧块脏状态区分的重写次数与版本和。
  rewrite_stats_t rewrite_stats;

  // 本事务各提交阶段累计占用的单调时钟时长。
  phase_durations_t phase_durations;

  // 跟踪事务在写入、准备和提交等排序阶段中的位置。
  OrderingHandle handle;

  // 由创建者提供，销毁时可借用尚未清理的事务。
  on_destruct_func_t on_destruct;

  // 创建后固定操作来源，决定读者校验及写许可要求。
  const src_t src;

  // Cache 创建事务时分配编号，空编号不能用来认领写许可。
  transaction_id_t trans_id = TRANS_ID_NULL;

  // 在准备记录与取得日志起始序号之间暂存反向引用变更。
  backref_entry_refs_t backref_entries;

  // 默认允许触碰缓存，构造时以调用方传入的提示为准。
  cache_hint_t cache_hint = CACHE_HINT_TOUCH;

  // 以源逻辑地址索引副本的目标地址和长度，每个源最多一个条目。
  std::map<laddr_t, lmapping_t> copied_lba_keys;
  // 首次登记复制关系时保存的同步更新函数。
  update_copied_lba_key_func_t update_copied_lba_key;
};
// 异步上下文用同一引用类型延长事务寿命。
using TransactionRef = Transaction::Ref;

// 前台写入和后台回收共用分片写许可，客户端先预留空间，避免持有许可等待回收。
/**
 * writer_gate_t
 *
 * Single writer per shard: every writing transaction (client batches,
 * write_meta, mkfs and the background transactions) holds the gate from
 * creation until it commits. READ and weak transactions never take it.
 *
 * A gate holder must never wait for background work, since background
 * transactions need the gate to make progress. Client writers therefore
 * reserve their projected usage before taking the gate, see
 * TransactionManager::reserve_writer_usage().
 *
 * TODO: an allocation that fails while holding the gate aborts, see
 * TransactionManager::wait_background_for_alloc(). With a cold tier, hot
 * space is freed by demote, which needs the gate too, so a demote or
 * clean turn has to run before starting a writer that wouldn't fit.
 */
class writer_gate_t {
public:
  /// Owns the gate: clears the holder, then releases the unit.
  // 持有者用这个对象跨异步等待保留写许可，离开作用域时自动释放。
  class units_t {
  public:
    // 默认状态不关联任何门，也不占用许可。
    units_t() = default;
    // 获取成功后同时接管门的地址和信号量单位。
    units_t(writer_gate_t &gate, seastar::semaphore_units<> units)
      : gate(&gate), units(std::move(units)) {}
    // 移走许可时清空来源的门指针，防止来源析构误清持有者。
    units_t(units_t &&other) noexcept
      : gate(std::exchange(other.gate, nullptr)),
        units(std::move(other.units)) {}
    // 移动赋值时交换门指针，再移交底层信号量单位。
    units_t &operator=(units_t &&other) noexcept {
      std::swap(gate, other.gate);
      units = std::move(other.units);
      return *this;
    }
    // 禁止复制构造，只有一个对象负责归还该许可。
    units_t(const units_t &) = delete;
    // 禁止通过复制赋值共享释放责任。
    units_t &operator=(const units_t &) = delete;
    // 析构函数体先撤销持有者编号，成员随后归还信号量单位。
    ~units_t() {
      // 空对象和已被移走的对象不应改动当前写者。
      if (gate) {
        // 先清编号，避免下一位取得许可时仍看到前任身份。
        gate->holder = TRANS_ID_NULL;
      }
    }
  private:
    // 非拥有指针指向分片上的门，门的寿命须覆盖许可对象。
    writer_gate_t *gate = nullptr;
    // 通过成员析构归还单位，正常返回和异常展开都能释放。
    seastar::semaphore_units<> units;
  };

  // 前台修改和后台写事务都需串行，弱事务与普通读者不占许可。
  static bool is_writer(Transaction::src_t src, bool is_weak) {
    return !is_weak && src != Transaction::src_t::READ;
  }

  // 异步等待唯一写许可，此时尚未创建并登记写事务。
  seastar::future<units_t> acquire() {
    // 信号量无可用单位时排队，不能先占门再等待依赖此门的后台回收。
    return seastar::get_units(sem, 1
    ).then([this](auto units) {
      // 把许可移交给调用方，调用方需持有至写事务结束。
      return units_t(*this, std::move(units));
    });
  }

  // 取得许可并创建事务后，登记当前持有者以便分配路径判断能否等待。
  void set_holder(const Transaction &t) {
    // 空编号保留给无持有者状态。
    assert(t.get_trans_id() != TRANS_ID_NULL);
    holder = t.get_trans_id();
  }

  // 仅当非空编号相符才认定为持有者，持有者分配失败不能等待后台腾空间。
  bool is_held_by(const Transaction &t) const {
    return holder != TRANS_ID_NULL && holder == t.get_trans_id();
  }

private:
  // 允许许可对象在归还信号量前清除持有者。
  friend class units_t;

  // 初始只有一个单位，限制同一分片同时活跃的写事务数。
  seastar::semaphore sem{1};
  // 记录已登记的写事务编号，刚取得许可尚未登记时也为空。
  transaction_id_t holder = TRANS_ID_NULL;
};

/// Should only be used with dummy staged-fltree node extent manager
inline TransactionRef make_test_transaction() {
  static transaction_id_t next_id = 0;
  return boost::intrusive_ptr(new Transaction(
    get_dummy_ordering_handle(),
    false,
    Transaction::src_t::MUTATE,
    [](Transaction&) {},
    ++next_id,
    CACHE_HINT_TOUCH)
  );
}
}

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::os::seastore::io_stat_t> : fmt::ostream_formatter {};
#endif
