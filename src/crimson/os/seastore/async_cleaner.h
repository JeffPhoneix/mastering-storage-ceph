// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <optional>

#include <boost/intrusive/set.hpp>
#include <seastar/core/condition-variable.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/metrics_types.hh>
#include <seastar/core/semaphore.hh>

#include "common/ceph_time.h"

#include "osd/osd_types.h"

#include "crimson/common/config_proxy.h"
#include "crimson/common/failsafe_full_ratio.h"
#include "crimson/os/seastore/cached_extent.h"
#include "crimson/os/seastore/seastore_types.h"
#include "crimson/os/seastore/segment_manager.h"
#include "crimson/os/seastore/segment_manager_group.h"
#include "crimson/os/seastore/randomblock_manager_group.h"
#include "crimson/os/seastore/transaction.h"
#include "crimson/os/seastore/transaction_interruptor.h"
#include "crimson/os/seastore/segment_seq_allocator.h"

namespace crimson::os::seastore {

/*
 * segment_info_t
 *
 * Maintains the tracked information for a segment.
 * It is read-only outside segments_info_t.
 */
// 一项对应一个物理段，复用时段号不变，写入身份随分配轮次重建。
struct segment_info_t {
  // 设备号和设备内段号共同定位该项，设备登记完毕后统一赋值。
  segment_id_t id = NULL_SEG_ID;

  // segment_info_t is initiated as set_empty()
  // 新建条目先视为空段，挂载识别到旧段后直接改为已封段。
  Segment::segment_state_t state = Segment::segment_state_t::EMPTY;

  // Will be non-null for any segments in the current journal
  // 写入流的段序号，日志保护按此序号比较，不能按物理段号比较。
  segment_seq_t seq = NULL_SEG_SEQ;

  // 区分日志与段外写入，空段没有用途。
  segment_type_t type = segment_type_t::NULL_SEG;

  // 数据类别随段头恢复，空段以枚举末值表示未指定。
  data_category_t category = data_category_t::NUM;

  // 源段的重写代次决定回收时向放置层建议的下一代次。
  rewrite_gen_t generation = NULL_GENERATION;

  // 已知区间的平均修改时间，用于比较回收候选的年龄。
  sea_time_point modify_time = NULL_TIME;

  // Might be unavailable(0), see mount() -> init_modify_time()
  // 时间样本按区间个数加权，只有段头时间时该数仍可为零。
  std::size_t num_extents = 0;

  // 从段首算起的写入终点，单位为字节，挂载恢复的已封段按整段计。
  segment_off_t written_to = 0;

  // 日志尾所在段即使只有后半段仍被依赖，也必须保留整段。
  bool is_in_journal(journal_seq_t tail_committed) const {
    return type == segment_type_t::JOURNAL &&
           tail_committed.segment_seq <= seq;
  }

  // 只有空段能被下一次分配直接选中。
  bool is_empty() const {
    return state == Segment::segment_state_t::EMPTY;
  }

  // 已封段不再追加，是否可回收还要检查日志尾。
  bool is_closed() const {
    return state == Segment::segment_state_t::CLOSED;
  }

  // 仅打开状态允许分配器推进写入终点。
  bool is_open() const {
    return state == Segment::segment_state_t::OPEN;
  }

  // 挂载直接恢复段头属性，并把传入的段长用作写入终点。
  void init_closed(segment_seq_t, segment_type_t,
                   data_category_t, rewrite_gen_t,
                   segment_off_t);

  // 为本轮追加设置序号、用途、类别和代次。
  void set_open(segment_seq_t, segment_type_t,
                data_category_t, rewrite_gen_t);

  // 归还段时清空旧写入流及年龄信息。
  void set_empty();

  // 关闭后保留已有写入信息直到释放。
  void set_closed();

  // 缺少尾部统计时只能恢复单个时间，不能推断区间数。
  void init_modify_time(sea_time_point _modify_time) {
    // 该路径只接受尚无样本的条目和有效时间。
    ceph_assert(modify_time == NULL_TIME);
    ceph_assert(num_extents == 0);
    ceph_assert(_modify_time != NULL_TIME);
    modify_time = _modify_time;
  }

  // 按区间数量将一批修改时间合入段平均值。
  void update_modify_time(sea_time_point _modify_time, std::size_t _num_extents) {
    // 段关闭后时间已进入排序集合，不能再直接改写。
    ceph_assert(!is_closed());
    assert(_modify_time != NULL_TIME);
    assert(_num_extents != 0);
    // 第一批样本直接确定均值和权重。
    if (modify_time == NULL_TIME) {
      modify_time = _modify_time;
      num_extents = _num_extents;
    } else {
      // 先用旧权重计算均值，再累加本批数量供下一次使用。
      modify_time = get_average_time(
          modify_time, num_extents, _modify_time, _num_extents);
      num_extents += _num_extents;
    }
  }
};

std::ostream& operator<<(std::ostream&, const segment_info_t&);

/*
 * segments_info_t
 *
 * Keep track of all segments and related information.
 */
// 统一维护本层段表、各状态数量和可用空间，外部只读单段信息。
class segments_info_t {
public:
  // 首次登记设备前先建立空表及零计数。
  segments_info_t() {
    reset();
  }

  // 以组合段号查询，只允许通过状态转换接口修改账目。
  const segment_info_t& operator[](segment_id_t id) const {
    return segments[id];
  }

  // 分配与选段从设备表中的第一个段开始遍历。
  auto begin() const {
    return segments.begin();
  }

  // 返回跨设备遍历的终点。
  auto end() const {
    return segments.end();
  }

  // 设备登记完毕后才能取得本层物理段总数。
  std::size_t get_num_segments() const {
    assert(segments.size() > 0);
    return segments.size();
  }
  // 本层所有设备使用相同的每段字节数。
  segment_off_t get_segment_size() const {
    assert(segment_size > 0);
    return segment_size;
  }
  // 从受保护日志总段数中扣除这个数量即可估计受保护的已封段数。
  std::size_t get_num_in_journal_open() const {
    return num_in_journal_open;
  }
  // 按用途统计的日志段还包括已越过日志尾、尚未释放的段。
  std::size_t get_num_type_journal() const {
    return num_type_journal;
  }
  // 段外段计数同时包含打开和已封状态。
  std::size_t get_num_type_ool() const {
    return num_type_ool;
  }
  // 打开数用于估算多个写入流同时占用的空间。
  std::size_t get_num_open() const {
    return num_open;
  }
  // 每个空段都能贡献一整段可写空间。
  std::size_t get_num_empty() const {
    return num_empty;
  }
  // 已封段数还需扣除日志保护部分才是可回收段数。
  std::size_t get_num_closed() const {
    return num_closed;
  }
  std::size_t get_count_open_journal() const {
    return count_open_journal;
  }
  std::size_t get_count_open_ool() const {
    return count_open_ool;
  }
  std::size_t get_count_release_journal() const {
    return count_release_journal;
  }
  std::size_t get_count_release_ool() const {
    return count_release_ool;
  }
  std::size_t get_count_close_journal() const {
    return count_close_journal;
  }
  std::size_t get_count_close_ool() const {
    return count_close_ool;
  }

  // 返回管理器报告的本层总容量，单位为字节。
  std::size_t get_total_bytes() const {
    return total_bytes;
  }
  /// the available space that is writable, including in open segments
  // 空段可整段写入，打开段只计写入终点之后的余量。
  std::size_t get_available_bytes() const {
    return num_empty * get_segment_size() + avail_bytes_in_open;
  }
  /// the unavailable space that is not writable
  // 不可直接写入的空间同时包含存活数据和等待整段回收的空洞。
  std::size_t get_unavailable_bytes() const {
    assert(total_bytes >= get_available_bytes());
    return total_bytes - get_available_bytes();
  }
  // 单独提供打开段剩余字节，计算不可回收空间时需要扣除它。
  std::size_t get_available_bytes_in_open() const {
    return avail_bytes_in_open;
  }
  // 当前可写比例尚未扣减在途事务的预计需求。
  double get_available_ratio() const {
    return (double)get_available_bytes() / (double)total_bytes;
  }

  // 分配器上报的写入终点可以早于设备写完成，不能用它代替提交回调发布的日志头。
  journal_seq_t get_submitted_journal_head() const {
    // 挂载恢复旧段不会设置当前写入段，首次开段前返回空序号。
    if (unlikely(journal_segment_id == NULL_SEG_ID)) {
      return JOURNAL_SEQ_NULL;
    }
    // 当前日志段可以已关闭，但必须仍有有效的日志身份。
    auto &segment_info = segments[journal_segment_id];
    assert(!segment_info.is_empty());
    assert(segment_info.type == segment_type_t::JOURNAL);
    assert(segment_info.seq != NULL_SEG_SEQ);
    // 同时保留滚动序号和物理位置，跨段时以序号区分先后。
    return journal_seq_t{
      segment_info.seq,
      paddr_t::make_seg_paddr(
        journal_segment_id,
        segment_info.written_to)
    };
  }

  // 取已封段中最早的有效修改时间，供年龄评分归一化。
  sea_time_point get_time_bound() const {
    // 没有样本时返回空时间，由评分函数选择默认年龄因子。
    if (!modify_times.empty()) {
      return *modify_times.begin();
    } else {
      return NULL_TIME;
    }
  }

  // 重新挂载时丢弃整个段表和累计数据。
  void reset();

  // 为一台设备加入默认空段，并校验段长与其他设备一致。
  void add_segment_manager(SegmentManager &segment_manager);

  // 将段表键回填到条目，便于拿到单条信息时定位所属设备。
  void assign_ids() {
    for (auto &item : segments) {
      item.second.id = item.first;
    }
  }

  // initiate non-empty segments, the others are by default empty
  // 挂载识别出的非空段按已封状态登记，不计作运行时打开。
  void init_closed(segment_id_t, segment_seq_t, segment_type_t,
                   data_category_t, rewrite_gen_t);

  // 占用空段并转移可写容量，日志换段还要核对前驱序号。
  void mark_open(segment_id_t, segment_seq_t, segment_type_t,
                 data_category_t, rewrite_gen_t);

  // 底层释放完成后撤销用途统计和时间样本。
  void mark_empty(segment_id_t);

  // 封段时扣除剩余可写字节，登记最终修改时间。
  void mark_closed(segment_id_t);

  // 接收分配器提供的新终点，按两次偏移之差扣减可写字节。
  void update_written_to(segment_type_t, paddr_t);

  // 仅有段头时可选择性地恢复修改时间。
  void init_modify_time(
      segment_id_t id, sea_time_point tp) {
    // 空时间不构成样本，保留条目的未知状态。
    if (tp == NULL_TIME) {
      return;
    }

    segments[id].init_modify_time(tp);
  }

  // 在封段之前累积写入或记录扫描得到的时间样本。
  void update_modify_time(
      segment_id_t id, sea_time_point tp, std::size_t num) {
    // 不含区间的记录不贡献权重，允许它没有修改时间。
    if (num == 0) {
      return;
    }

    // 非零权重必须与有效时间成对出现。
    assert(tp != NULL_TIME);
    segments[id].update_modify_time(tp, num);
  }

private:
  // See reset() for member initialization
  // 以设备号和设备内段号索引本层所有物理段。
  segment_map_t<segment_info_t> segments;

  // 首台设备确定的公共段长，以字节计。
  segment_off_t segment_size;

  // 最近一次运行时打开的日志段，关闭后仍保留到下次换段。
  segment_id_t journal_segment_id;
  // 仍可追加的日志段数，用于从日志保护范围中分离已封段。
  std::size_t num_in_journal_open;
  // 已分配且用途为日志的段数，释放时才扣减。
  std::size_t num_type_journal;
  // 所有未释放的段外段数量。
  std::size_t num_type_ool;

  // 尚能接收写入位置更新的段数。
  std::size_t num_open;
  // 可立即重新分配的整段数。
  std::size_t num_empty;
  // 已停止写入且尚未释放的整段数。
  std::size_t num_closed;

  std::size_t count_open_journal;
  std::size_t count_open_ool;
  std::size_t count_release_journal;
  std::size_t count_release_ool;
  std::size_t count_close_journal;
  std::size_t count_close_ool;

  // 各设备可用容量之和，作为本层空间比例的分母。
  std::size_t total_bytes;
  // 仅汇总打开段的可追加字节，封段时移除该段余量。
  std::size_t avail_bytes_in_open;

  // 每个具有有效时间的已封段贡献一个样本，允许多个段时间相同。
  std::multiset<sea_time_point> modify_times;
};

std::ostream &operator<<(std::ostream &, const segments_info_t &);

/**
 * Callback interface for querying extents and operating on transactions.
 */
// 清理器和裁剪器通过此接口借用事务管理器的事务、缓存与重写能力。
class ExtentCallbackInterface {
public:
  virtual ~ExtentCallbackInterface() = default;

  // 在同一分片统计后台事务的来源及在途数量。
  virtual shard_stats_t& get_shard_stats() = 0;

  // 获取与前台写入共用的单许可信号量，串行化写事务。
  virtual writer_gate_t& get_writer_gate() = 0;

  /// Creates empty transaction
  /// weak transaction should be type READ
  // 创建带来源与缓存提示的事务，弱事务只能用于读。
  virtual TransactionRef create_transaction(
    Transaction::src_t,
    const char *name,
    cache_hint_t cache_hint = CACHE_HINT_TOUCH,
    bool is_weak=false) = 0;

  /// Creates empty transaction with interruptible context.
  /// A writing transaction holds the writer gate, see writer_gate_t.
  // 为一次可中断操作保留事务引用，写操作还需持有分片写许可。
  template <typename Func>
  auto with_transaction_intr(
      Transaction::src_t src,
      const char* name,
      cache_hint_t cache_hint,
      Func &&f) {
    // 普通读和写都走非弱事务路径，是否排队由来源决定。
    return do_with_transaction_intr<Func, false>(
        src, name, cache_hint, std::forward<Func>(f));
  }

  // 弱读固定使用读来源，不加入写者队列。
  template <typename Func>
  auto with_transaction_weak(
      const char* name,
      cache_hint_t cache_hint,
      Func &&f) {
    return do_with_transaction_intr<Func, true>(
        Transaction::src_t::READ, name, cache_hint, std::forward<Func>(f)
    ).handle_error(
      // 弱读不应因事务冲突返回重试信号，其他错误沿原类型传播。
      crimson::ct_error::eagain::assert_failure("unexpected eagain"),
      crimson::ct_error::pass_further_all{}
    );
  }

  // 读取首次变脏位置早于上界的区间，保留可中断的错误返回。
  /// See Cache::get_next_dirty_extents
  using get_next_dirty_extents_iertr = base_iertr;
  using get_next_dirty_extents_ret = get_next_dirty_extents_iertr::future<
    std::vector<CachedExtentRef>>;
  // 按完整区间累计字节，最后一个区间可以使本批总量超过预算。
  virtual get_next_dirty_extents_ret get_next_dirty_extents(
    Transaction &t,     ///< [in] current transaction
    journal_seq_t bound,///< [in] return extents with dirty_from < bound
    size_t max_bytes    ///< [in] return up to max_bytes of extents
  ) = 0;

  /**
   * rewrite_extent
   *
   * Updates t with operations moving the passed extents to a new
   * segment.  extent may be invalid, implementation must correctly
   * handle finding the current instance if it is still alive and
   * otherwise ignore it.
   */
  // 单区间重写只把改动加入事务，调用者另行提交。
  using rewrite_extent_iertr = base_iertr;
  using rewrite_extent_ret = rewrite_extent_iertr::future<>;
  // 传入候选引用、建议代次和修改时间，由实现复查是否仍需重写。
  virtual rewrite_extent_ret rewrite_extent(
    Transaction &t,
    CachedExtentRef extent,
    rewrite_gen_t target_generation,
    sea_time_point modify_time) = 0;

  // 批量重写共享同一事务，返回时本批改动已准备好提交。
  using rewrite_extents_iertr = base_iertr;
  using rewrite_extents_ret = rewrite_extents_iertr::future<>;
  // 目标代次和放置提示用于迁移，脏区间可由事务管理器另选策略。
  virtual rewrite_extents_ret rewrite_extents(
    Transaction &t,
    std::vector<CachedExtentRef> &extents,
    rewrite_gen_t target_generation,
    placement_hint_t hint,
    sea_time_point modify_time) = 0;

  /**
   * promote_extent
   *
   * Promote an extent located from slow devices to the faster devices.
   * When the type of extent is ObjectDataBlock, the original extent won't
   * be retired, so that this extent is located in two differenct devices
   * at the same time, which is helpful to reduce the cost of cleaner process.
   * The others follow the normal rewrite process but its rewrite generation
   * will be INIT_GENERATION(XXX: or the maximum generation of the hot tier?).
   */
  // 提升操作可能保留慢层副本，调用方需要等待事务提交才能确认变化。
  using promote_extent_iertr = base_iertr;
  using promote_extent_ret = promote_extent_iertr::future<>;
  // 在当前事务中处理一个已取得引用的候选区间。
  virtual promote_extent_ret promote_extent(
    Transaction &t,
    CachedExtentRef extent) = 0;

  // 从给定物理位置开始扫描，挑出仍在冷层的对象数据块进行提升。
  virtual promote_extent_ret promote_extents_from_disk(
    Transaction &t,
    paddr_t paddr) = 0;

  /**
   * demote_region
   *
   * Demote the logical extents promoted from the slower device and evict
   * the extents to the cold tier under the given laddr prefix.
   */
  // 分开记录已降层和已驱逐的字节，供调用者判断本轮进度。
  struct demote_region_res_t {
    // 利用现有慢层副本完成降层的字节数。
    std::size_t demoted_size = 0;
    // 需要驱逐到冷层的区间字节数。
    std::size_t evicted_size = 0;
    // 达到预算可能提前退出，只有处理完目标范围才置位。
    bool complete = false;
  };
  // 降层操作异步返回处理量及范围是否结束。
  using demote_region_iertr = base_iertr;
  using demote_region_ret = demote_region_iertr::future<
    demote_region_res_t>;
  // 限定逻辑地址前缀和本次可处理的字节预算。
  virtual demote_region_ret demote_region(
    Transaction &t,
    laddr_t prefix,
    std::size_t max_proceed_size) = 0;

  /**
   * maybe_remove_shadow
   *
   * Remove the shadow of the extent if it exists
   */
  // 删除影子副本与后续重写属于同一事务。
  using maybe_remove_shadow_iertr = base_iertr;
  using maybe_remove_shadow_ret =
    maybe_remove_shadow_iertr::future<>;
  // 仅在存在影子时安排移除，失败则不继续重写该区间。
  virtual maybe_remove_shadow_ret maybe_remove_shadow(
    Transaction &t,
    CachedExtent &e) = 0;

  /**
   * get_extents_if_live
   *
   * Returns extent at specified location if still referenced by
   * lba_manager and not removed by t.
   *
   * See TransactionManager::get_extents_if_live and
   * LBAManager::get_physical_extent_if_live.
   */
  // 存活查询允许一条候选映射返回多个区间引用。
  using get_extents_if_live_iertr = base_iertr;
  using get_extents_if_live_ret = get_extents_if_live_iertr::future<
    std::list<CachedExtentRef>>;
  // 结合类型、物理范围及逻辑地址复查，空列表表示无需搬迁。
  virtual get_extents_if_live_ret get_extents_if_live(
    Transaction &t,
    extent_types_t type,
    paddr_t addr,
    laddr_t laddr,
    extent_len_t len) = 0;

  /**
   * submit_transaction_direct
   *
   * Submits transaction without any space throttling.
   */
  // 直接提交跳过前台预留阶段，仍需等待日志提交和流水线收尾。
  using submit_transaction_direct_iertr = base_iertr;
  using submit_transaction_direct_ret =
    submit_transaction_direct_iertr::future<>;
  // 可选序号只标记本次实际合并的反向映射进度。
  virtual submit_transaction_direct_ret submit_transaction_direct(
    Transaction &t,
    std::optional<journal_seq_t> seq_to_trim = std::nullopt) = 0;

private:
  // 把创建事务推迟到获得写许可之后，避免排队期间持有过期事务视图。
  template <typename Func, bool IsWeak>
  auto do_with_transaction_intr(
      Transaction::src_t src,
      const char* name,
      cache_hint_t cache_hint,
      Func &&f) {
    // 移入业务回调，使异步等待结束后仍能执行一次。
    auto run = [this, src, name, cache_hint,
                f=std::forward<Func>(f)]() mutable {
      // 持有事务引用直到回调返回的异步操作完成或失败。
      return seastar::do_with(
        create_transaction(src, name, cache_hint, IsWeak),
        [this, f=std::move(f)](auto &ref_t) mutable {
          // 只有非弱且来源不是读的事务才登记为当前写者。
          if (writer_gate_t::is_writer(ref_t->get_src(), IsWeak)) {
            // 记录事务编号，供提交路径核对写许可归属。
            get_writer_gate().set_holder(*ref_t);
          }
          // 在该事务的中断上下文内调用业务逻辑。
          return with_trans_intr(
            *ref_t,
            [f=std::move(f)](auto& t) mutable {
              return f(t);
            }
          );
        }
      );
    };
    using ret_t = decltype(run());
    // 读事务不等待写许可，普通读仍可能因冲突被中断。
    if (!writer_gate_t::is_writer(src, IsWeak)) {
      return ret_t(run());
    }
    // The gate wait is wrapped in the errorator of the result, so the
    // returned future type is unchanged.
    using ertr_t = typename seastar::futurize<ret_t>::errorator_type;
    // 把等待信号量的异步结果接入原错误链，取得唯一许可后才运行写操作。
    return ertr_t::make_errorator_future(
      get_writer_gate().acquire()
    ).safe_then([run=std::move(run)](auto units) mutable {
      // 持有许可直至整个事务回调收尾，正常或异常退出都会先清除持有者再归还许可。
      return seastar::do_with(
        std::move(units),
        [run=std::move(run)](auto &) mutable {
          return run();
        });
    });
  }
};

/**
 * Callback interface to wake up background works
 */
// 后台调度器接收空间变化通知，统一决定哪些等待者可以继续。
struct BackgroundListener {
  // 状态顺序用于判断挂载和空间扫描是否已经完成。
  enum class state_t {
    // 尚未进入挂载或后台尚未就绪便已停止。
    STOP,
    // 正在恢复设备及段布局。
    MOUNT,
    // 扫描存活区间以重建空间账目。
    SCAN_SPACE,
    // 允许后台循环执行裁剪与回收。
    RUNNING,
    // 正在停止或已经停止后台循环，已恢复的账目仍然可用。
    HALT,
  };

  virtual ~BackgroundListener() = default;
  // 写入位置或空间压力变化后重新检查后台工作条件。
  virtual void maybe_wake_background() = 0;
  // 仅当阻塞条件解除时通知等待者，醒来还须重新申请额度。
  virtual void maybe_wake_blocked_io() = 0;
  // 唤醒分层存储中负责提升区间的后台任务。
  virtual void maybe_wake_promote() = 0;
  // 返回当前分片后台流程所处阶段。
  virtual state_t get_state() const = 0;

  // 停机收尾阶段仍算就绪，因此不能据此推断后台循环仍在运行。
  bool is_ready() const {
    return get_state() >= state_t::RUNNING;
  }
};

/**
 * Callback interface for Journal
 */
// 日志实现通过此接口发布进度，后台据此保护仍需重放的日志范围。
class JournalTrimmer {
public:
  // 是否保留分配记录由事务管理器根据整套设备后端决定。
  JournalTrimmer(bool tail_include_alloc)
    : tail_include_alloc(tail_include_alloc) {}
  // get the committed journal head
  // 返回打开日志时的起点或最近提交的记录起点，换段后可能仍指向前一段。
  virtual journal_seq_t get_journal_head() const = 0;

  // set the committed journal head
  // 提交回调提供本次记录起始序号，不能回退。
  virtual void set_journal_head(journal_seq_t) = 0;

  // get the opened journal head sequence
  // 查询分段日志已打开的最新段序号。
  virtual segment_seq_t get_journal_head_sequence() const = 0;

  // set the opened journal head sequence
  // 打开日志段时登记新序号，先于该段首笔记录提交。
  virtual void set_journal_head_sequence(segment_seq_t) = 0;

  // get the committed journal dirty tail
  // 脏尾指向仍被未重写区间依赖的最早日志位置。
  virtual journal_seq_t get_dirty_tail() const = 0;

  // get the committed journal alloc tail
  // 分配尾反映尚未合入反向映射树的记录进度。
  virtual journal_seq_t get_alloc_tail() const = 0;

  // set the committed journal tails
  // 空序号保留对应的旧尾，未启用分配尾时即使传入有效序号也忽略。
  virtual void update_journal_tails(
      journal_seq_t dirty_tail, journal_seq_t alloc_tail) = 0;

  // try reserve the projected usage in journal
  // returns if the reservation is successful
  // if the reservation is successful, user should call
  // release_inline_usage to restore.
  // 按字节尝试预留内联日志用量，失败不留下本次增量。
  virtual bool try_reserve_inline_usage(std::size_t usage) = 0;

  // release the projected usage in journal
  // 归还已成功取得的内联预留，不能重复扣减。
  virtual void release_inline_usage(std::size_t usage) = 0;

  virtual ~JournalTrimmer() {}

  // 返回当前仍需保护的最早日志位置。
  journal_seq_t get_journal_tail() const {
    // 任一类记录仍被依赖就必须保留，取两个尾中较早者。
    if (tail_include_alloc) {
      return std::min(get_alloc_tail(), get_dirty_tail());
    } else {
      // 无需保留分配记录时只看脏尾。
      return get_dirty_tail();
    }
  }

  // 返回一轮裁剪预计需要的空间字节数，供后台提前预留。
  virtual std::size_t get_trim_size_per_cycle() const = 0;

  // 已提交头及所有启用的尾都有效后，才能依赖日志窗口判断空间。
  bool check_is_ready() const {
    return (get_journal_head() != JOURNAL_SEQ_NULL &&
            get_dirty_tail() != JOURNAL_SEQ_NULL &&
            (get_alloc_tail() != JOURNAL_SEQ_NULL ||
             !tail_include_alloc));
  }

  // 按首尾序号计算受保护的段数，包括刚打开但尚未提交记录的段。
  std::size_t get_num_rolls() const {
    // 初始化尚未凑齐所需位置时不推算保护范围。
    if (!check_is_ready()) {
      return 0;
    }
    // 已提交头必须位于有效尾与最新开段之间。
    assert(get_journal_head().segment_seq >=
           get_journal_tail().segment_seq);
    assert(get_journal_head_sequence() >=
           get_journal_head().segment_seq);
    // 首尾位于同一段时仍需保留这一整段。
    return get_journal_head_sequence() + 1 -
           get_journal_tail().segment_seq;
  }
protected:
  // 只有各层均为随机块且未开启 seastore_lbc_test_stress 时，工厂才关闭分配尾约束。
  bool tail_include_alloc = true;
};

class BackrefManager;
class LBAManager;
class JournalTrimmerImpl;
// 放置管理器持有裁剪器，日志和清理器通过引用共享进度。
using JournalTrimmerImplRef = std::unique_ptr<JournalTrimmerImpl>;

/**
 * Journal trimming implementation
 */
// 根据已提交窗口安排反向映射合并和脏区间重写。
class JournalTrimmerImpl : public JournalTrimmer {
public:
  // 日志距离与每轮工作量均按字节配置。
  struct config_t {
    /// Number of minimum bytes to start trimming dirty,
    //	this must be larger than or equal to min_journal_dirty_bytes,
    //	otherwise trim_dirty may never happen.
    // 脏窗口严格超过此值才常规启动，单轮推进量另算。
    std::size_t target_journal_dirty_bytes = 0;
    /// Number of minimum bytes to stop trimming allocation
    /// (having the corresponding backrefs unmerged)
    // 尚未合并的分配日志达到目标范围后可停止常规合并。
    std::size_t target_journal_alloc_bytes = 0;
    /// Number of minimum dirty bytes of the journal.
    // 限制本轮脏尾目标，使其与头之间留有最小距离。
    std::size_t min_journal_dirty_bytes = 0;
    /// Number of maximum bytes to block user transactions.
    // 从日志头回退该距离得到前台限流的比较界限。
    std::size_t max_journal_bytes = 0;
    /// Number of bytes to rewrite dirty per cycle
    // 每轮允许推进的脏日志跨度，与实际搬迁的区间总长度可能不同。
    std::size_t rewrite_dirty_bytes_per_cycle = 0;
    /// Number of bytes to rewrite dirty per transaction
    // 每笔事务挑选脏区间时的累计长度预算。
    std::size_t rewrite_dirty_bytes_per_trans = 0;
    /// Maximum number of bytes of new backref extents per cycle
    // 合并反向映射时按新建树节点字节数限制批次。
    std::size_t max_backref_bytes_per_cycle = 0;

    // 构造时检查启动阈值、保留窗口和批量预算的相对关系。
    void validate() const;

    // 按日志后端把段长或环形记录区跨度转换为默认阈值。
    static config_t get_default(
        std::size_t roll_size, backend_type_t type);

    static config_t get_test(
        std::size_t roll_size, backend_type_t type);
  };

  // 按日志设备绑定滚动范围，存在缓存层时日志后端由缓存层决定。
  JournalTrimmerImpl(
    store_index_t store_index,
    BackrefManager &backref_manager,
    config_t config,
    backend_type_t type,
    device_off_t roll_start,
    device_off_t roll_size,
    bool tail_include_alloc);

  ~JournalTrimmerImpl() = default;

  /*
   * JournalTrimmer interfaces
   */

  // 日志打开后即可取得初始位置，无需等待首笔事务提交。
  journal_seq_t get_journal_head() const final {
    return journal_head;
  }

  // 在日志提交或初始化时设置有效头位置并触发后台检查。
  void set_journal_head(journal_seq_t) final;

  // 分段清理按已开段序号计算保护范围，避免漏掉尚未提交的新段。
  segment_seq_t get_journal_head_sequence() const final {
    return journal_head_seq;
  }

  // 新日志段需要与此前的开段进度连续。
  void set_journal_head_sequence(segment_seq_t) final;

  // 取得未完成脏区间重写所需的保留起点。
  journal_seq_t get_dirty_tail() const final {
    return journal_dirty_tail;
  }

  // 取得未合并分配记录的保留起点，关闭该约束时可以为空。
  journal_seq_t get_alloc_tail() const final {
    return journal_alloc_tail;
  }

  // 验证两条进度的单调性后通知后台和等待空间的请求。
  void update_journal_tails(
      journal_seq_t dirty_tail, journal_seq_t alloc_tail) final;

  // 反向映射预算和本轮脏尾推进额度相加，供调度器预留空间。
  std::size_t get_trim_size_per_cycle() const final {
    return config.max_backref_bytes_per_cycle +
      get_dirty_bytes_to_trim();
  }

  // 日志设备的地址类型决定跨界偏移算法。
  backend_type_t get_backend_type() const {
    return backend_type;
  }

  // 借用事务管理器的回调，裁剪时通过它构造并提交写事务。
  void set_extent_callback(ExtentCallbackInterface *cb) {
    extent_callback = cb;
  }

  // 借用后台监听器，日志进度变化时由它决定是否唤醒任务。
  void set_background_callback(BackgroundListener *cb) {
    background_callback = cb;
  }

  // 清除开段和提交进度以便重新初始化，已有预留不在这里归还。
  void reset() {
    journal_head_seq = NULL_SEG_SEQ;
    journal_head = JOURNAL_SEQ_NULL;
    journal_dirty_tail = JOURNAL_SEQ_NULL;
    journal_alloc_tail = JOURNAL_SEQ_NULL;
  }

  // 任一启用的日志窗口超过对应目标就有常规裁剪工作。
  bool should_trim() const {
    return should_trim_alloc() || should_start_trim_dirty();
  }

  // 按最大窗口反推的尾界限严格晚于有效尾加预留字节时才阻塞。
  bool should_block_io_on_trim() const {
    return get_tail_limit() >
      get_journal_tail().add_offset(
        backend_type, reserved_usage, roll_start, roll_size);
  }

  // 先试加本次内联用量，让判断看到全部在途预留。
  bool try_reserve_inline_usage(std::size_t usage) final {
    reserved_usage += usage;
    // 拒绝时立即撤回本次增量，成功时由调用者负责归还。
    if (should_block_io_on_trim()) {
      reserved_usage -= usage;
      return false;
    } else {
      return true;
    }
  }

  // 归还额度前检查总量，避免无符号数下溢。
  void release_inline_usage(std::size_t usage) final {
    ceph_assert(reserved_usage >= usage);
    reserved_usage -= usage;
  }

  // 强制模式跳过启动判断，内部仍按各自预算处理。
  seastar::future<> trim(bool force);

  // 构造唯一持有的裁剪器，引用的反向映射管理器须覆盖其使用期。
  static JournalTrimmerImplRef create(
      store_index_t store_index,
      BackrefManager &backref_manager,
      config_t config,
      backend_type_t type,
      device_off_t roll_start,
      device_off_t roll_size,
      bool tail_include_alloc) {
    return std::make_unique<JournalTrimmerImpl>(
        store_index,
        backref_manager, config, type, roll_start,
        roll_size, tail_include_alloc);
  }

  struct stat_printer_t {
    const JournalTrimmerImpl &trimmer;
    bool detailed = false;
  };
  friend std::ostream &operator<<(std::ostream &, const stat_printer_t &);

private:
  // 常规启动看目标窗口，恰好达到目标时不启动。
  bool should_start_trim_dirty() const {
    return get_dirty_tail_target() > journal_dirty_tail;
  }

  // 每笔重写后比较已发布的脏尾与本轮固定终点。
  bool should_stop_trim_dirty(const journal_seq_t &target) const {
    return target <= journal_dirty_tail;
  }

  // 不依赖分配尾时允许跳过常规反向映射合并。
  bool can_drop_backref() const {
    return !tail_include_alloc;
  }

  // 判断分配尾是否仍落在本次需要合并的目标之前。
  bool should_trim_alloc() const {
    // 可丢弃反向映射时无需读取可能尚未初始化的分配尾。
    if (can_drop_backref()) {
      return false;
    }
    return get_alloc_tail_target() > journal_alloc_tail;
  }

  // 写者冲突由单次写入包装器断言，裁剪辅助函数保留输入输出错误。
  using trim_ertr = crimson::errorator<
    crimson::ct_error::input_output_error>;
  // 可连续提交多批脏区间，直至实际脏尾达到目标。
  trim_ertr::future<> trim_dirty();

  // 单笔事务合并一批按日志序号排列的映射变更。
  trim_ertr::future<> trim_alloc();

  // 计算前台限流使用的最早允许位置。
  journal_seq_t get_tail_limit() const;
  journal_seq_t get_dirty_tail_min_target() const;
  // 按启动窗口计算常规脏尾阈值。
  journal_seq_t get_dirty_tail_target() const;
  // 将本轮允许推进的字节数转换为脏尾目标位置。
  journal_seq_t get_dirty_tail_target_per_cycle() const;
  // 计算合并反向映射时允许选取的最大日志位置。
  journal_seq_t get_alloc_tail_target() const;
  std::size_t get_dirty_journal_size() const;
  std::size_t get_alloc_journal_size() const;
  // 按日志布局跨段或跨圈计算头到脏尾的字节距离。
  std::size_t get_journal_dirty_bytes() const {
    return journal_head.relative_to(
      backend_type,
      journal_dirty_tail,
      roll_start,
      roll_size);
  }
  // 只允许把超过最小保留窗口的部分计入本轮额度。
  std::size_t get_max_dirty_bytes_to_trim() const {
    auto journal_dirty_bytes = get_journal_dirty_bytes();
    // 窗口较短时直接返回零，避免无符号减法回绕。
    if (journal_dirty_bytes <= config.min_journal_dirty_bytes) {
      return 0;
    }
    return journal_dirty_bytes - config.min_journal_dirty_bytes;
  }
  // 在最小保留距离之外再应用单轮推进上限。
  std::size_t get_dirty_bytes_to_trim() const {
    return std::min(get_max_dirty_bytes_to_trim(),
		    config.rewrite_dirty_bytes_per_cycle);
  }
  void register_metrics(store_index_t store_index);

  // 非持有指针，在启动裁剪前由外层接入事务管理器。
  ExtentCallbackInterface *extent_callback = nullptr;
  // 进度通知和就绪检查都经由所属分片的后台调度器。
  BackgroundListener *background_callback = nullptr;
  // 负责把缓存的分配与释放变更合并到树中。
  BackrefManager &backref_manager;

  // 每个裁剪器独立保存按本日志布局换算的字节预算。
  config_t config;
  // 决定日志偏移使用段内地址还是设备内块地址。
  backend_type_t backend_type;
  // 分段从零开始，环形日志从跳过头块后的记录区起点开始。
  device_off_t roll_start;
  // 一次序号滚动覆盖的字节数。
  device_off_t roll_size;

  // 最近打开的日志段序号，初始尚未分配。
  segment_seq_t journal_head_seq = NULL_SEG_SEQ;
  // 已提交日志位置，计算各类目标时共用的基准。
  journal_seq_t journal_head;
  // 提交时脏列表为空则取本次记录起点，最老区间尚无序号则沿用旧尾。
  journal_seq_t journal_dirty_tail;
  // 最老未合并分配变更的位置，启用此约束且无待合并项时使用本次记录起点。
  journal_seq_t journal_alloc_tail;

  // 成功预留且尚未归还的内联字节总数。
  std::size_t reserved_usage;

  seastar::metrics::metric_group metrics;
};

std::ostream &operator<<(
    std::ostream &, const JournalTrimmerImpl::stat_printer_t &);

/**
 * Callback interface for managing available segments
 */
// 段分配器经由此接口把设备写入进度同步给回收器。
class SegmentProvider {
public:
  // 查询段的序号、用途及时间样本，供封段写尾使用。
  virtual const segment_info_t& get_seg_info(segment_id_t id) const = 0;

  // 占用一个空段并返回物理段号，调用方随后打开底层段。
  virtual segment_id_t allocate_segment(
      segment_seq_t, segment_type_t, data_category_t, rewrite_gen_t) = 0;

  // 在段尾写入和设备关闭成功后结束可追加状态。
  virtual void close_segment(segment_id_t) = 0;

  // set the submitted segment writes in order
  // 按新的物理写入终点扣除打开段余量。
  virtual void update_segment_avail_bytes(segment_type_t, paddr_t) = 0;

  // 以区间个数为权重累积段修改时间。
  virtual void update_modify_time(
      segment_id_t, sea_time_point, std::size_t) = 0;

  // 借用清理器持有的设备组执行实际段操作。
  virtual SegmentManagerGroup* get_segment_manager_group() = 0;

  virtual ~SegmentProvider() {}
};

// 跟踪每段仍被引用的区间字节，与只能顺序推进的写入位置分开。
class SpaceTrackerI {
public:
  // 登记段内指定字节范围，返回更新后的整段存活量。
  virtual int64_t allocate(
    segment_id_t segment,
    segment_off_t offset,
    extent_len_t len) = 0;

  // 撤销原范围占用，返回剩余的存活字节数。
  virtual int64_t release(
    segment_id_t segment,
    segment_off_t offset,
    extent_len_t len) = 0;

  // 按物理段号查询存活字节，用于封段和回收决策。
  virtual int64_t get_usage(
    segment_id_t segment) const = 0;

  virtual bool equals(const SpaceTrackerI &other) const = 0;

  virtual std::unique_ptr<SpaceTrackerI> make_empty() const = 0;

  virtual void dump_usage(segment_id_t) const = 0;

  // 以段容量为分母计算存活比例。
  virtual double calc_utilization(segment_id_t segment) const = 0;

  virtual void reset() = 0;

  virtual ~SpaceTrackerI() = default;
};
// 每个分段清理器独占本层使用的空间跟踪器。
using SpaceTrackerIRef = std::unique_ptr<SpaceTrackerI>;

// 常规挂载只汇总每段存活字节，避免为每个块保存位图。
class SpaceTrackerSimple : public SpaceTrackerI {
  // 同一条目同时提供实际占用和计算比例的分母。
  struct segment_bytes_t {
    // 区间分配时增加、退役时减少的字节数。
    int64_t live_bytes = 0;
    // 对应设备的段长，单位为字节。
    segment_off_t total_bytes = 0;
  };
  // Tracks live space for each segment
  // 按物理段号保存各自的用量，不能在不同设备间混算。
  segment_map_t<segment_bytes_t> live_bytes_by_segment;

  // 用有符号差量统一登记分配和释放，返回该段的新用量。
  int64_t update_usage(segment_id_t segment, int64_t delta) {
    live_bytes_by_segment[segment].live_bytes += delta;
    // 存活字节不能为负，释放必须有匹配的原始占用。
    assert(live_bytes_by_segment[segment].live_bytes >= 0);
    return live_bytes_by_segment[segment].live_bytes;
  }
public:
  SpaceTrackerSimple(const SpaceTrackerSimple &) = default;
  // 按管理器提供的设备布局建立所有段的初始条目。
  SpaceTrackerSimple(const std::vector<SegmentManager*> &sms) {
    for (auto sm : sms) {
      // 每个物理段都从零存活量和设备给定的段长开始。
      live_bytes_by_segment.add_device(
	sm->get_device_id(),
	sm->get_num_segments(),
	{0, sm->get_segment_size()});
    }
  }

  // 简单跟踪只累计长度，不根据偏移检测范围重叠。
  int64_t allocate(
    segment_id_t segment,
    segment_off_t offset,
    extent_len_t len) final {
    return update_usage(segment, len);
  }

  // 先转为有符号长度再取负，避免按无符号数计算释放量。
  int64_t release(
    segment_id_t segment,
    segment_off_t offset,
    extent_len_t len) final {
    return update_usage(segment, -(int64_t)len);
  }

  // 读取单段存活量，无需遍历其他段。
  int64_t get_usage(segment_id_t segment) const final {
    return live_bytes_by_segment[segment].live_bytes;
  }

  // 用浮点除法保留不足一整段的占用比例。
  double calc_utilization(segment_id_t segment) const final {
    auto& seg_bytes = live_bytes_by_segment[segment];
    return (double)seg_bytes.live_bytes / (double)seg_bytes.total_bytes;
  }

  void dump_usage(segment_id_t) const final;

  void reset() final {
    for (auto &i : live_bytes_by_segment) {
      i.second = {0, 0};
    }
  }

  SpaceTrackerIRef make_empty() const final {
    auto ret = SpaceTrackerIRef(new SpaceTrackerSimple(*this));
    ret->reset();
    return ret;
  }

  bool equals(const SpaceTrackerI &other) const;
};

class SpaceTrackerDetailed : public SpaceTrackerI {
  class SegmentMap {
    int64_t used = 0;
    segment_off_t total_bytes = 0;
    std::vector<bool> bitmap;

  public:
    SegmentMap(
      size_t blocks,
      segment_off_t total_bytes)
    : total_bytes(total_bytes),
      bitmap(blocks, false) {}

    int64_t update_usage(int64_t delta) {
      used += delta;
      return used;
    }

    int64_t allocate(
      device_segment_id_t segment,
      segment_off_t offset,
      extent_len_t len,
      const extent_len_t block_size);

    int64_t release(
      device_segment_id_t segment,
      segment_off_t offset,
      extent_len_t len,
      const extent_len_t block_size);

    int64_t get_usage() const {
      return used;
    }

    void dump_usage(extent_len_t block_size) const;

    double calc_utilization() const {
      return (double)used / (double)total_bytes;
    }

    void reset() {
      used = 0;
      for (auto &&i: bitmap) {
	i = false;
      }
    }
  };

  // Tracks live space for each segment
  segment_map_t<SegmentMap> segment_usage;
  std::vector<size_t> block_size_by_segment_manager;

public:
  SpaceTrackerDetailed(const SpaceTrackerDetailed &) = default;
  SpaceTrackerDetailed(const std::vector<SegmentManager*> &sms)
  {
    block_size_by_segment_manager.resize(DEVICE_ID_MAX, 0);
    for (auto sm : sms) {
      segment_usage.add_device(
	sm->get_device_id(),
	sm->get_num_segments(),
	SegmentMap(
	  sm->get_segment_size() / sm->get_block_size(),
	  sm->get_segment_size()));
      block_size_by_segment_manager[sm->get_device_id()] = sm->get_block_size();
    }
  }

  int64_t allocate(
    segment_id_t segment,
    segment_off_t offset,
    extent_len_t len) final {
    return segment_usage[segment].allocate(
      segment.device_segment_id(),
      offset,
      len,
      block_size_by_segment_manager[segment.device_id()]);
  }

  int64_t release(
    segment_id_t segment,
    segment_off_t offset,
    extent_len_t len) final {
    return segment_usage[segment].release(
      segment.device_segment_id(),
      offset,
      len,
      block_size_by_segment_manager[segment.device_id()]);
  }

  int64_t get_usage(segment_id_t segment) const final {
    return segment_usage[segment].get_usage();
  }

  double calc_utilization(segment_id_t segment) const final {
    return segment_usage[segment].calc_utilization();
  }

  void dump_usage(segment_id_t seg) const final;

  void reset() final {
    for (auto &i: segment_usage) {
      i.second.reset();
    }
  }

  SpaceTrackerIRef make_empty() const final {
    auto ret = SpaceTrackerIRef(new SpaceTrackerDetailed(*this));
    ret->reset();
    return ret;
  }

  bool equals(const SpaceTrackerI &other) const;
};

template <typename T>
class block_map_t {
public:
  block_map_t() {
    device_to_blocks.resize(DEVICE_ID_MAX_VALID);
    device_block_size.resize(DEVICE_ID_MAX_VALID);
  }
  void add_device(device_id_t device, std::size_t blocks, const T& init,
		  size_t block_size) {
    ceph_assert(device <= DEVICE_ID_MAX_VALID);
    ceph_assert(device_to_blocks[device].size() == 0);
    ceph_assert(blocks > 0);
    device_to_blocks[device].resize(blocks, init);
    total_blocks += blocks;
    device_block_size[device] = block_size;
  }
  void clear() {
    device_to_blocks.clear();
    device_to_blocks.resize(DEVICE_ID_MAX_VALID);
    total_blocks = 0;
  }

  T& operator[](paddr_t block) {
    ceph_assert(device_to_blocks[block.get_device_id()].size() != 0);
    auto &blk = block.as_blk_paddr();
    auto block_id = get_block_id(block.get_device_id(), blk.get_device_off());
    return device_to_blocks[block.get_device_id()][block_id];
  }
  const T& operator[](paddr_t block) const {
    ceph_assert(device_to_blocks[block.get_device_id()].size() != 0);
    auto &blk = block.as_blk_paddr();
    auto block_id = get_block_id(block.get_device_id(), blk.get_device_off());
    return device_to_blocks[block.get_device_id()][block_id];
  }

  auto begin() {
    return iterator<false>::lower_bound(*this, 0, 0);
  }
  auto begin() const {
    return iterator<true>::lower_bound(*this, 0, 0);
  }

  auto end() {
    return iterator<false>::end_iterator(*this);
  }
  auto end() const {
    return iterator<true>::end_iterator(*this);
  }

  size_t size() const {
    return total_blocks;
  }

  uint64_t get_block_size(device_id_t device_id) {
    return device_block_size[device_id];
  }

  uint32_t get_block_id(device_id_t device_id, device_off_t blk_off) const {
    auto block_size = device_block_size[device_id];
    return blk_off == 0 ? 0 : blk_off/block_size;
  }

  template <bool is_const = false>
  class iterator {
    /// points at set being iterated over
    std::conditional_t<
      is_const,
      const block_map_t &,
      block_map_t &> parent;

    /// points at current device, or DEVICE_ID_MAX_VALID if is_end()
    device_id_t device_id;

    /// segment at which we are pointing, 0 if is_end()
    device_off_t blk_off;

    /// holds referent for operator* and operator-> when !is_end()
    std::optional<
      std::pair<
        const device_off_t,
	std::conditional_t<is_const, const T&, T&>
	>> current;

    bool is_end() const {
      return device_id == DEVICE_ID_MAX_VALID;
    }

    uint32_t get_block_id() {
      return parent.get_block_id(device_id, blk_off);
    }

    void find_valid() {
      assert(!is_end());
      auto &device_vec = parent.device_to_blocks[device_id];
      if (device_vec.size() == 0 ||
	  get_block_id() == device_vec.size()) {
	while (++device_id < DEVICE_ID_MAX_VALID&&
	       parent.device_to_blocks[device_id].size() == 0);
	blk_off = 0;
      }
      if (is_end()) {
	current = std::nullopt;
      } else {
	current.emplace(
	  blk_off,
	  parent.device_to_blocks[device_id][get_block_id()]
	);
      }
    }

    iterator(
      decltype(parent) &parent,
      device_id_t device_id,
      device_off_t device_block_off)
      : parent(parent), device_id(device_id),
	blk_off(device_block_off) {}

  public:
    static iterator lower_bound(
      decltype(parent) &parent,
      device_id_t device_id,
      device_off_t block_off) {
      if (device_id == DEVICE_ID_MAX_VALID) {
	return end_iterator(parent);
      } else {
	auto ret = iterator{parent, device_id, block_off};
	ret.find_valid();
	return ret;
      }
    }

    static iterator end_iterator(
      decltype(parent) &parent) {
      return iterator{parent, DEVICE_ID_MAX_VALID, 0};
    }

    iterator<is_const>& operator++() {
      assert(!is_end());
      auto block_size = parent.device_block_size[device_id];
      blk_off += block_size;
      find_valid();
      return *this;
    }

    bool operator==(iterator<is_const> rit) {
      return (device_id == rit.device_id &&
	      blk_off == rit.blk_off);
    }

    bool operator!=(iterator<is_const> rit) {
      return !(*this == rit);
    }
    template <bool c = is_const, std::enable_if_t<c, int> = 0>
    const std::pair<const device_off_t, const T&> *operator->() {
      assert(!is_end());
      return &*current;
    }
    template <bool c = is_const, std::enable_if_t<!c, int> = 0>
    std::pair<const device_off_t, T&> *operator->() {
      assert(!is_end());
      return &*current;
    }
    template <bool c = is_const, std::enable_if_t<c, int> = 0>
    const std::pair<const device_off_t, const T&> &operator*() {
      assert(!is_end());
      return *current;
    }
    template <bool c = is_const, std::enable_if_t<!c, int> = 0>
    std::pair<const device_off_t, T&> &operator*() {
      assert(!is_end());
      return *current;
    }
  };
  std::vector<std::vector<T>> device_to_blocks;
  std::vector<size_t> device_block_size;
  size_t total_blocks = 0;
};

class RBMSpaceTracker {
  struct random_block_t {
    bool used = false;
    void allocate() {
      used = true;
    }
    void release() {
      used = false;
    }
  };
  block_map_t<random_block_t> block_usage;

public:
  RBMSpaceTracker(const RBMSpaceTracker &) = default;
  RBMSpaceTracker(const std::vector<RandomBlockManager*> &rbms) {
    for (auto rbm : rbms) {
      block_usage.add_device(
	rbm->get_device_id(),
	rbm->get_device()->get_available_size() / rbm->get_block_size(),
	{false},
	rbm->get_block_size());
    }
  }

  void allocate(
    paddr_t addr,
    extent_len_t len) {
    paddr_t cursor = addr;
    paddr_t end = addr.add_offset(len);
    do {
      block_usage[cursor].allocate();
      cursor = cursor.add_offset(
	block_usage.get_block_size(addr.get_device_id()));
    } while (cursor < end);
  }

  void release(
    paddr_t addr,
    extent_len_t len) {
    paddr_t cursor = addr;
    paddr_t end = addr.add_offset(len);
    do {
      block_usage[cursor].release();
      cursor = cursor.add_offset(
	block_usage.get_block_size(addr.get_device_id()));
    } while (cursor < end);
  }

  void reset() {
    for (auto &i : block_usage) {
      i.second = {false};
    }
  }

  std::unique_ptr<RBMSpaceTracker> make_empty() const {
    auto ret = std::make_unique<RBMSpaceTracker>(*this);
    ret->reset();
    return ret;
  }
  friend class RBMCleaner;
};
using RBMSpaceTrackerRef = std::unique_ptr<RBMSpaceTracker>;

/*
 * AsyncCleaner
 *
 * Interface for ExtentPlacementManager::BackgroundProcess
 * to do background cleaning.
 */
// 每层设备由一个清理器管理，后台统一通过此接口预留空间和推进回收。
class AsyncCleaner {
public:
  // 与后台监听器共用状态定义，避免挂载扫描与运行时记账混淆。
  using state_t = BackgroundListener::state_t;

  // 登记本分片的后台调度器，空间变化时交由它判断唤醒条件。
  virtual void set_background_callback(BackgroundListener *) = 0;

  // 接入查询存活性、重写区间和提交事务所需的回调。
  virtual void set_extent_callback(ExtentCallbackInterface *) = 0;

  // 分段后端返回段表，随机块后端返回空指针。
  virtual const segments_info_t* get_segments_info() const = 0;

  // 提供本层容量统计，分层配置由调用者汇总各层。
  virtual store_statfs_t get_stat() const = 0;

  virtual void print(std::ostream &, bool is_detailed) const = 0;

  virtual bool check_usage_is_empty() const = 0;

  // 挂载通过异步结果传播设备错误。
  using mount_ertr = base_ertr;
  using mount_ret = mount_ertr::future<>;
  // 恢复本层设备状态，完成后还需由上层扫描存活空间。
  virtual mount_ret mount() = 0;

  // 空间扫描用绝对物理地址和字节长度登记既有占用。
  virtual void mark_space_used(paddr_t, extent_len_t) = 0;

  // 区间退役时撤销所属设备的占用，能否立即复用取决于后端。
  virtual void mark_space_free(paddr_t, extent_len_t) = 0;

  // 确认新分配，随机块后端在取得地址时已计入用量。
  virtual void commit_space_used(paddr_t, extent_len_t) = 0;

  // try reserve the projected usage in cleaner
  // returns if the reservation is successful
  // if the reservation is successful, user should call
  // release_projected_usage to restore.
  // 仅成功时持有预计字节额度，组合预留部分成功时由调用方撤销。
  virtual bool try_reserve_projected_usage(std::size_t) = 0;

  // 提交收尾或预留回滚时按原申请量归还额度。
  virtual void release_projected_usage(std::size_t) = 0;

  // Returns true when the allocator is full (failsafe limit) and writes should
  // be refused. Only RBMCleaner overrides this; SegmentCleaner returns false.
  // 默认不触发设备满保护，分段空间压力另由回收限流控制。
  virtual bool is_storage_full() const { return false; }

  // 判断当前是否应等待回收，供后台决定能否通知阻塞请求。
  virtual bool should_block_io_on_clean() const = 0;

  // 判断是否具备执行一轮回收的条件。
  virtual bool can_clean_space() const = 0;

  // 判断空间压力是否已达常规回收阈值。
  virtual bool should_clean_space() const = 0;

  // 返回存活字节占总容量的比例，供后台判断高占用状态。
  virtual double get_alive_ratio() const = 0;

  // 单轮回收可向后台调度器返回输入输出错误，调度器将其视为致命错误。
  using clean_space_ertr = base_ertr;
  using clean_space_ret = clean_space_ertr::future<>;
  // 完成一轮不保证已经释放整段。
  virtual clean_space_ret clean_space() = 0;

  // 返回本层设备集合，用于建立设备号到清理器的路由。
  virtual const std::set<device_id_t>& get_device_ids() const = 0;

  // 标识本层的物理地址布局，可能与另一层不同。
  virtual backend_type_t get_backend_type() const = 0;

  // 给调度器提供单轮回收的预计字节数，用于跨层预留。
  virtual std::size_t get_reclaim_size_per_cycle() const = 0;

  // Periodic hook for adaptive threshold control. Default: no-op.
  // 后台每轮结束后可更新本层阈值，未实现此策略的后端沿用原行为。
  virtual void maybe_adjust_thresholds() {}

#ifdef UNIT_TESTS_BUILT
  virtual void prefill_fragmented_devices() {}
#endif

  // test only
  virtual bool check_usage(bool has_cold_tier) = 0;

  struct stat_printer_t {
    const AsyncCleaner &cleaner;
    bool detailed = false;
  };

  virtual ~AsyncCleaner() {}
};

// 后台分别持有主层和可选冷层的清理器。
using AsyncCleanerRef = std::unique_ptr<AsyncCleaner>;

std::ostream &operator<<(
    std::ostream &, const AsyncCleaner::stat_printer_t &);

class SegmentCleaner;
using SegmentCleanerRef = std::unique_ptr<SegmentCleaner>;

// 分段后端同时服务前台开段与后台迁移，两条路径共享段表。
class SegmentCleaner : public SegmentProvider, public AsyncCleaner {
public:
  /// Config
  // 三个比例决定何时回收及阻塞，字节预算决定每轮扫描跨度。
  struct config_t {
    /// Ratio of maximum available space to disable reclaiming.
    // 实际可写比例低于此值时，结合空洞比例判断是否常规回收。
    double available_ratio_gc_max = 0;
    /// Ratio of minimum available space to force reclaiming.
    // 扣除预留后的可写比例低于此值时优先回收并限制新预留。
    double available_ratio_hard_limit = 0;
    /// Ratio of minimum reclaimable space to stop reclaiming.
    // 不可写空间中未被存活区间占用的比例须严格超过该值。
    double reclaim_ratio_gc_threshold = 0;
    /// Number of bytes to reclaim per cycle
    // 每轮覆盖的物理地址字节数，实际搬迁量由存活情况决定。
    std::size_t reclaim_bytes_per_cycle = 0;

    // 常规回收要早于硬限制触发，且扫描步长必须能推进游标。
    void validate() const {
      ceph_assert(available_ratio_gc_max > available_ratio_hard_limit);
      ceph_assert(reclaim_bytes_per_cycle > 0);
    }

    // 默认在可写比例低于百分之十五时检查空洞比例，每轮扫描 1 MiB。
    static config_t get_default() {
      return config_t{
        .15,  // available_ratio_gc_max
        .1,   // available_ratio_hard_limit
        .1,   // reclaim_ratio_gc_threshold
        1<<20 // reclaim_bytes_per_cycle
      };
    }

    static config_t get_test() {
      return config_t{
        .99,  // available_ratio_gc_max
        .2,   // available_ratio_hard_limit
        .6,   // reclaim_ratio_gc_threshold
        1<<20 // reclaim_bytes_per_cycle
      };
    }
  };

  // 接收本层设备组所有权，借用反向映射和段外序号服务。
  SegmentCleaner(
    store_index_t store_index,
    config_t config,
    SegmentManagerGroupRef&& sm_group,
    BackrefManager &backref_manager,
    SegmentSeqAllocator &segment_seq_allocator,
    rewrite_gen_t max_rewrite_generation,
    bool detailed,
    bool is_cold);

  // 只给实际承载分段日志的清理器绑定裁剪器。
  void set_journal_trimmer(JournalTrimmer &_trimmer) {
    trimmer = &_trimmer;
  }

  // 创建本层实例，冷层标记决定回收事务来源，代次上限由层次布局决定。
  static SegmentCleanerRef create(
      store_index_t store_index,
      config_t config,
      SegmentManagerGroupRef&& sm_group,
      BackrefManager &backref_manager,
      SegmentSeqAllocator &ool_seq_allocator,
      rewrite_gen_t max_rewrite_generation,
      bool detailed,
      bool is_cold = false) {
    return std::make_unique<SegmentCleaner>(store_index,
        config, std::move(sm_group), backref_manager,
        ool_seq_allocator, max_rewrite_generation,
	detailed, is_cold);
  }

  /*
   * SegmentProvider interfaces
   */

  // 分配器封段前从这里取得写尾所需的段信息。
  const segment_info_t& get_seg_info(segment_id_t id) const final {
    return segments[id];
  }

  // 返回已在内存中登记为打开的段号。
  segment_id_t allocate_segment(
      segment_seq_t, segment_type_t, data_category_t, rewrite_gen_t) final;

  // 底层关闭完成后停止把段尾余量算作可用。
  void close_segment(segment_id_t segment) final;

  // 写入器推进终点时同步修正可写容量。
  void update_segment_avail_bytes(segment_type_t type, paddr_t offset) final {
    // 不承载日志的层只应收到段外写入进度。
    assert(type == segment_type_t::OOL ||
           trimmer != nullptr); // segment_type_t::JOURNAL
    // 先扣减余量再通知后台，保证压力判断看到最新位置。
    segments.update_written_to(type, offset);
    background_callback->maybe_wake_background();
  }

  // 向尚未关闭的段补入一批按区间数加权的时间。
  void update_modify_time(
      segment_id_t id, sea_time_point tp, std::size_t num_extents) final {
    // 非空批次必须有修改时间，零区间批次由段表忽略。
    ceph_assert(num_extents == 0 || tp != NULL_TIME);
    segments.update_modify_time(id, tp, num_extents);
  }

  // 返回设备组借用指针，所有权仍归清理器。
  SegmentManagerGroup* get_segment_manager_group() final {
    return sm_group.get();
  }

  /*
   * AsyncCleaner interfaces
   */

  // 保存后台监听器以查询挂载阶段和通知空间变化。
  void set_background_callback(BackgroundListener *cb) final {
    background_callback = cb;
  }

  // 保存事务接口供分批查询、迁移和提交使用。
  void set_extent_callback(ExtentCallbackInterface *cb) final {
    extent_callback = cb;
  }

  // 上层打开写入流前可据此检查是否有足够的空段。
  const segments_info_t* get_segments_info() const final {
   return &segments;
  }

  // 对外按存活量报告容量，其中包含需要回收后才能写入的空间。
  store_statfs_t get_stat() const final {
    store_statfs_t st;
    st.total = segments.get_total_bytes();
    // 这里的可用量包含已失效区间留下的空洞，前台预留另查可追加字节。
    st.available = segments.get_total_bytes() - stats.used_bytes;
    // 已分配和已存储两个字段都采用本层存活字节数。
    st.allocated = stats.used_bytes;
    st.data_stored = stats.used_bytes;

    // TODO add per extent type counters for omap_allocated and
    // internal metadata
    return st;
  }

  void print(std::ostream &, bool is_detailed) const final;

  bool check_usage_is_empty() const final {
    return space_tracker->equals(*space_tracker->make_empty());
  }

  // 读取段头、段尾，必要时扫描日志记录以重建段表。
  mount_ret mount() final;

  // 按分段地址增加全层和单段存活量。
  void mark_space_used(paddr_t, extent_len_t) final;

  // 退役只改变存活量，不能使段内写指针回退。
  void mark_space_free(paddr_t, extent_len_t) final;
  
  // 缓存完成提交时登记新区间，分配器此前已单独扣减可追加空间。
  void commit_space_used(paddr_t addr, extent_len_t len) final {
    mark_space_used(addr, len);
  }

  // 将本次需求纳入预计占用，低于硬限制时可能拒绝。
  bool try_reserve_projected_usage(std::size_t) final;

  // 按原需求撤销预留并通知阻塞请求复查。
  void release_projected_usage(size_t) final;

  // 判断是否存在可通过等待分段回收缓解的空间压力。
  bool should_block_io_on_clean() const final {
    assert(background_callback->is_ready());
    // 没有可回收段时不能依靠该清理器取得进展，因此不在此阻塞。
    if (get_segments_reclaimable() == 0) {
      // No CLOSED segments to reclaim
      return false;
    }
    // 预留后的可写比例恰好等于硬限制时仍放行。
    auto aratio = get_projected_available_ratio();
    return aratio < config.available_ratio_hard_limit;
  }

  // 有已封且不受日志保护的段就具备回收条件，与阈值无关。
  bool can_clean_space() const final {
    assert(background_callback->is_ready());
    return get_segments_reclaimable() > 0;
  }

  // 常规调度同时考虑预计可写量、实际可写量和空洞占比。
  bool should_clean_space() const final {
    assert(background_callback->is_ready());
    // 候选集合为空时，即使容量紧张也不能启动选段。
    if (get_segments_reclaimable() == 0) {
      return false;
    }
    // 实际比例按当前写入位置计算，预计比例还扣除未归还的预留。
    auto aratio = segments.get_available_ratio();
    auto projected_aratio = get_projected_available_ratio();
    // 空洞比例以不可写字节为分母，不局限于本次可选的段。
    auto rratio = get_reclaim_ratio();
    // should_block_io_on_clean() uses projected ratio; mirror that here so the
    // cleaner wakes whenever IO would block, not only when actual space is low.
    // 预计值跌破硬限制即可触发，否则要求实际余量偏低且空洞足够多。
    return (
      (projected_aratio < config.available_ratio_hard_limit) ||
      ((aratio < config.available_ratio_gc_max) &&
       (rratio > config.reclaim_ratio_gc_threshold))
    );
  }

  // 继续当前段或选取新段，异步完成一个范围的存活区间迁移。
  clean_space_ret clean_space() final;

  // Predicate for the autotune override: returns true when greedy's pick frees
  // significantly more space than the formula's pick.
  // See doc/dev/crimson/seastore.rst#cleaner-gc-autotune.
  // 只有贪心候选可释放比例达到配置倍数时才考虑替换原选择。
  static bool should_override_to_greedy(
      double picked_free, double greedy_free, double ratio) {
    // Guard against picked_free near zero (1/1024 of a segment): the ratio
    // comparison is meaningless against a near-zero denominator.
    constexpr double kMinPickedFreeForRatio = 1.0 / 1024.0;
    // 原候选可释放比例低于 1/1024 时跳过倍数比较。
    return picked_free >= kMinPickedFreeForRatio &&
           greedy_free >= ratio * picked_free;
  }

  // 根据打开段峰值及突发预留量重算本层阈值。
  void maybe_adjust_thresholds() final;

  // 分层路由使用本组实际管理的设备号。
  const std::set<device_id_t>& get_device_ids() const final {
    return sm_group->get_device_ids();
  }

  // 本实现提供按段顺序追加的空间。
  backend_type_t get_backend_type() const final {
    return backend_type_t::SEGMENTED;
  }

  // 以扫描预算作为本轮可能需要的迁移空间估计。
  std::size_t get_reclaim_size_per_cycle() const final {
    return config.reclaim_bytes_per_cycle;
  }

  // Testing interfaces

  bool check_usage(bool has_cold_tier) final;

private:
  /*
   * 10 buckets for the number of closed segments by usage
   * 2 extra buckets for the number of open and empty segments
   */
  static constexpr double UTIL_STATE_OPEN = 1.05;
  static constexpr double UTIL_STATE_EMPTY = 1.15;
  static constexpr std::size_t UTIL_BUCKETS = 12;
  static std::size_t get_bucket_index(double util) {
    auto index = std::floor(util * 10);
    assert(index < UTIL_BUCKETS);
    return index;
  }
  // 打开和空闲状态使用特殊值，只有已封段返回真实存活比例。
  double calc_utilization(segment_id_t id) const {
    auto& info = segments[id];
    // 打开段的写入仍在推进，不与已封段一起按利用率排序。
    if (info.is_open()) {
      return UTIL_STATE_OPEN;
    } else if (info.is_empty()) {
      // 空段可直接分配，无需参与回收评分。
      return UTIL_STATE_EMPTY;
    } else {
      // 已封段按跟踪器中的存活量计算，结果必须小于一。
      auto ret = space_tracker->calc_utilization(id);
      assert(ret >= 0 && ret < 1);
      return ret;
    }
  }

  // journal status helpers

  // 以同一轮的当前时间和最早修改时间评估一个合格候选。
  double calc_gc_benefit_cost(
      segment_id_t id,
      const sea_time_point &now_time,
      const sea_time_point &bound_time) const;

  // 从全部已封段中排除日志保护范围后按策略选择。
  segment_id_t get_next_reclaim_segment() const;

  // 在相邻后台轮次间保存同一源段的扫描位置和放置代次。
  struct reclaim_state_t {
    // 源段写入时使用的代次。
    rewrite_gen_t generation;
    // 传给事务管理器的建议代次，实际放置还会考虑区间状态。
    rewrite_gen_t target_generation;
    // 段内扫描终点的字节上限。
    segment_off_t segment_size;
    // 本轮起点，首轮推进之前尚未设置。
    paddr_t start_pos;
    // 本轮终点也是下一轮起点，始终携带源段号。
    paddr_t end_pos;

    // 选段时一次确定建议代次，扫描游标从该段零偏移开始。
    static reclaim_state_t create(
        segment_id_t segment_id,
        rewrite_gen_t generation,
        segment_off_t segment_size) {

      rewrite_gen_t target_gen;
      // 初次进入重写流程的段至少要使用最低重写代次。
      if (generation < MIN_REWRITE_GENERATION) {
        target_gen = MIN_REWRITE_GENERATION;
      } else {
        // tolerate the target_gen to exceed MAX_REWRETE_GENERATION to make EPM
        // aware of its original generation for the decisions.
        // 已经重写过的段继续加一，保留超出当前层上限的意图供放置层判断。
        target_gen = generation + 1;
      }

      // 首次推进会把零偏移终点复制为起点。
      return {generation,
              target_gen,
              segment_size,
              P_ADDR_NULL,
              paddr_t::make_seg_paddr(segment_id, 0)};
    }

    // 从始终有效的终点提取段号，首轮开始前也可使用。
    segment_id_t get_segment_id() const {
      return end_pos.as_seg_paddr().get_segment_id();
    }

    // 终点到达段长只表示范围已划到段尾，释放还须等待该批提交。
    bool is_complete() const {
      return end_pos.as_seg_paddr().get_segment_off() >= segment_size;
    }

    // 按给定字节步长划定下一批，最后一批截断到段尾。
    void advance(std::size_t bytes) {
      assert(!is_complete());
      // 沿用上轮终点，使相邻扫描范围首尾相接。
      start_pos = end_pos;
      auto &end_seg_paddr = end_pos.as_seg_paddr();
      auto next_off = end_seg_paddr.get_segment_off() + bytes;
      // 剩余不足一个步长时保持原段号，直接将偏移设为段长。
      if (next_off > (std::size_t)segment_size) {
        end_seg_paddr.set_segment_off(segment_size);
      } else {
        end_seg_paddr.set_segment_off(next_off);
      }
    }
  };
  // 跨轮保留扫描进度，最后一批提交后即清空，段能否复用仍看段表状态。
  std::optional<reclaim_state_t> reclaim_state;

  /*
   * Segments calculations
   */
  // 日志保护覆盖从有效尾到最新打开段的全部滚动序号。
  std::size_t get_segments_in_journal() const {
    // 未绑定裁剪器的设备层不承担日志保护。
    if (trimmer != nullptr) {
      return trimmer->get_num_rolls();
    } else {
      return 0;
    }
  }
  // 从受保护段总数扣除仍打开的日志段，避免与打开段重复计算。
  std::size_t get_segments_in_journal_closed() const {
    auto in_journal = get_segments_in_journal();
    auto in_journal_open = segments.get_num_in_journal_open();
    // 当受保护总数尚小于已开日志段数时按零计，避免下溢。
    if (in_journal >= in_journal_open) {
      return in_journal - in_journal_open;
    } else {
      return 0;
    }
  }
  // 仅已封且已经脱离日志保护的段可被选中。
  std::size_t get_segments_reclaimable() const {
    assert(segments.get_num_closed() >= get_segments_in_journal_closed());
    return segments.get_num_closed() - get_segments_in_journal_closed();
  }

  /*
   * Space calculations
   */
  /// the unavailable space that is not reclaimable yet
  // 打开段已写部分与日志保护下的已封段共同构成暂不可回收空间。
  std::size_t get_unavailable_unreclaimable_bytes() const {
    auto ret = (segments.get_num_open() + get_segments_in_journal_closed()) *
               segments.get_segment_size();
    assert(ret >= segments.get_available_bytes_in_open());
    // 打开段尚可追加的尾部不属于不可写空间。
    return ret - segments.get_available_bytes_in_open();
  }
  /// the unavailable space that can be reclaimed
  // 可回收段按整段计量，其中仍可能包含必须搬迁的存活区间。
  std::size_t get_unavailable_reclaimable_bytes() const {
    auto ret = get_segments_reclaimable() * segments.get_segment_size();
    // 两类不可写空间相加应当恰好覆盖全部不可写字节。
    ceph_assert(ret + get_unavailable_unreclaimable_bytes() == segments.get_unavailable_bytes());
    return ret;
  }
  /// the unavailable space that is not alive
  // 从不可写容量扣除存活量，余数包括失效空间和封段空隙。
  std::size_t get_unavailable_unused_bytes() const {
    assert(segments.get_unavailable_bytes() > stats.used_bytes);
    return segments.get_unavailable_bytes() - stats.used_bytes;
  }
  // 估算回收潜力时使用全部不可写空间作为分母。
  double get_reclaim_ratio() const {
    // 设备还没有消耗可写空间时，空洞比例按零处理。
    if (segments.get_unavailable_bytes() == 0) return 0;
    return (double)get_unavailable_unused_bytes() / (double)segments.get_unavailable_bytes();
  }
  // 存活比例以全层容量为分母，与空洞比例并不互补。
  double get_alive_ratio() const final {
    return stats.used_bytes / (double)segments.get_total_bytes();
  }

  /*
   * Space calculations (projected)
   */
  // 从当前可追加字节中扣减在途预计需求。
  std::size_t get_projected_available_bytes() const {
    // 需求达到或超过可写量时将结果截为零，避免无符号下溢。
    return (segments.get_available_bytes() > stats.projected_used_bytes) ?
      segments.get_available_bytes() - stats.projected_used_bytes:
      0;
  }
  // 用本层总容量归一化预计余量，以便与硬限制比较。
  double get_projected_available_ratio() const {
    return (double)get_projected_available_bytes() /
      (double)segments.get_total_bytes();
  }

  // 缺尾恢复保留底层记录扫描的错误集合，由挂载路径分类处理。
  using scan_extents_ertr = SegmentManagerGroup::scan_valid_records_ertr;
  using scan_extents_ret = scan_extents_ertr::future<>;
  // 用段头识别本次分配的有效记录，扫描成功后登记已封段。
  scan_extents_ret scan_no_tail_segment(
    const segment_header_t& header,
    segment_id_t segment_id);

  void adjust_segment_util(double old_usage, double new_usage) {
    auto old_index = get_bucket_index(old_usage);
    auto new_index = get_bucket_index(new_usage);
    assert(stats.segment_util.buckets[old_index].count > 0);
    stats.segment_util.buckets[old_index].count--;
    stats.segment_util.buckets[new_index].count++;
  }

  // 挂载阶段把已恢复时间的条目计入已封段，并恢复段外分配进度。
  void init_mark_segment_closed(
      segment_id_t segment,
      segment_seq_t seq,
      segment_type_t s_type,
      data_category_t category,
      rewrite_gen_t generation) {
    // 只在挂载期允许从空段直接转为已封段，日志段必须属于日志所在层。
    assert(background_callback->get_state() == state_t::MOUNT);
    ceph_assert(s_type == segment_type_t::OOL ||
                trimmer != nullptr); // segment_type_t::JOURNAL
    auto old_usage = calc_utilization(segment);
    // 校验盘上代次适用于本层后，再改变段表及其状态计数。
    ceph_assert(is_rewrite_generation(generation, max_rewrite_generation));
    segments.init_closed(segment, seq, s_type, category, generation);
    auto new_usage = calc_utilization(segment);
    adjust_segment_util(old_usage, new_usage);
    // 段外序号只向较大值推进，日志序号由日志恢复路径另行设置。
    if (s_type == segment_type_t::OOL) {
      ool_segment_seq_allocator.set_next_segment_seq(seq);
    }
  }

  // 所属存储实例的索引，用于区分各实例的统计。
  store_index_t store_index;
  // 决定挂载时是否启用逐块跟踪。
  const bool detailed;
  // 为真时以冷层回收来源创建写事务。
  const bool is_cold;
  // Mutated by maybe_adjust_thresholds(): hard_limit tracks observed open-segment peak.
  // 本层独立维护的回收预算和可动态调整的阈值。
  config_t config;

  // Adaptive state: peak open segments observed since last adjust.
  // 当前采样窗口同时处于打开状态的最大段数。
  std::size_t peak_open_segments_window = 0;
  // 上次重算时间，默认时间点表示首轮无需等待。
  seastar::lowres_clock::time_point adaptive_last_time;

  // Peak projected_used with slow exponential decay per adjust cycle. Decay
  // 0.5% per 30s window = half-life ~1 hour: long enough not to forget peaks
  // mid-workload, short enough to re-discover lower floors over time.
  // 带时间衰减的预计占用峰值，以字节计，包含被拒绝的尝试。
  double peak_projected_used_decayed = 0.0;

  // 拥有本层设备组，负责读取段元数据和实际释放物理段。
  SegmentManagerGroupRef sm_group;
  // 借用反向映射管理器查找物理范围对应的区间。
  BackrefManager &backref_manager;

  // 独立记录各段存活量，封段不会清零。
  SpaceTrackerIRef space_tracker;
  // 维护段状态和写入边界，决定还有多少空间可直接追加。
  segments_info_t segments;

  struct {
    /**
     * used_bytes
     *
     * Bytes occupied by live extents
     */
    // 全部物理段中仍存活的区间字节总数。
    uint64_t used_bytes = 0;

    /**
     * projected_used_bytes
     *
     * Sum of projected bytes used by each transaction between throttle
     * acquisition and commit completion.  See try_reserve_projected_usage()
     */
    // 已取得且尚未归还的预计占用，尚未申请成功的增量会撤回。
    uint64_t projected_used_bytes = 0;
    uint64_t projected_count = 0;
    uint64_t projected_used_bytes_sum = 0;

    uint64_t closed_journal_used_bytes = 0;
    uint64_t closed_journal_total_bytes = 0;
    uint64_t closed_ool_used_bytes = 0;
    uint64_t closed_ool_total_bytes = 0;

    // 当前源段各成功批次累计的重写候选字节。
    uint64_t reclaiming_bytes = 0;
    // 已扫描完整段的累计候选长度，在发起设备释放前结转。
    uint64_t reclaimed_bytes = 0;
    // 同期完成扫描的整段容量，包含无需迁移的空洞。
    uint64_t reclaimed_segment_bytes = 0;

    seastar::metrics::histogram segment_util;
  } stats;
  seastar::metrics::metric_group metrics;
  void register_metrics();

  // optional, set if this cleaner is assigned to SegmentedJournal
  // 仅承载分段日志时有效，供选段时排除受保护范围。
  JournalTrimmer *trimmer = nullptr;

  // 借用事务管理器执行读查询及单次回收写入。
  ExtentCallbackInterface *extent_callback = nullptr;

  // 借用本分片后台调度器检查阶段并通知等待者。
  BackgroundListener *background_callback = nullptr;

  // TODO: drop once paddr->journal_seq_t is introduced
  // 挂载恢复时按已发现的段外序号更新共享分配器。
  SegmentSeqAllocator &ool_segment_seq_allocator;
  // 限制本层实际段代次，迁移建议值可以更高。
  const rewrite_gen_t max_rewrite_generation = NULL_GENERATION;

  // 选段策略决定如何权衡可腾空间、段龄与迁移代价。
  enum class gc_formula_t {
    // 优先选择存活比例最低的段。
    GREEDY,
    // 用相对年龄调整空间收益。
    BENEFIT,
    // 按段龄与可腾空间衡量收益，以存活数据读写量衡量成本。
    COST_BENEFIT,
  };
  // 构造时确定的基础策略，自动调整可覆盖单轮选择。
  gc_formula_t gc_formula;
};

class RBMCleaner;
using RBMCleanerRef = std::unique_ptr<RBMCleaner>;

// 随机块后端按区间直接分配和归还空间，不启动整段搬迁。
class RBMCleaner : public AsyncCleaner {
public:
  // 持有随机块设备组，借用同一事务管理器的反向和逻辑映射服务。
  RBMCleaner(
    store_index_t store_index,
    RBMDeviceGroupRef&& rb_group,
    BackrefManager &backref_manager,
    LBAManager &lba_manager,
    bool detailed,
    bool is_cold);

  // 由设备后端选择路径创建实例，设备组所有权随之转移。
  static RBMCleanerRef create(
      store_index_t store_index,
      RBMDeviceGroupRef&& rb_group,
      BackrefManager &backref_manager,
      LBAManager &lba_manager,
      bool detailed,
      bool is_cold) {
    return std::make_unique<RBMCleaner>(
      store_index,
      std::move(rb_group), backref_manager, lba_manager, detailed, is_cold);
  }

  // 向调用方提供设备组借用指针。
  RBMDeviceGroup* get_rb_group() {
    return rb_group.get();
  }

  /*
   * AsyncCleaner interfaces
   */

  // 保存后台调度器，释放空间或预留后由它判断是否唤醒请求。
  void set_background_callback(BackgroundListener *cb) final {
    background_callback = cb;
  }

  // 接入统一事务回调，随机块释放本身无需启动迁移事务。
  void set_extent_callback(ExtentCallbackInterface *cb) final {
    extent_callback = cb;
  }

  // 随机块没有段表，上层不能对它做空段数量检查。
  const segments_info_t* get_segments_info() const final {
   return nullptr;
  }

  // 对外统计包含专用日志区，数据区占用按挂载阶段选择来源。
  store_statfs_t get_stat() const final {
    store_statfs_t st;
    auto used = get_used_bytes();
    st.total = get_total_bytes();
    // 日志区整体不可用于数据分配，因此从可用量扣除并计入已分配量。
    st.available = get_total_bytes() - get_journal_bytes() - used;
    st.allocated = get_journal_bytes() + used;
    st.data_stored = get_journal_bytes() + used;
    return st;
  }

  // 存活比例只用内部数据字节计数作分子，与包含日志的容量报告不同。
  double get_alive_ratio() const final {
    return stats.used_bytes / (double)get_total_bytes();
  }

  void print(std::ostream &, bool is_detailed) const final;

  // 逐台打开本组随机块管理器。
  mount_ret mount() final;

  // 扫描已有映射时恢复数据区占用。
  void mark_space_used(paddr_t, extent_len_t) final;

  // 将退役范围归还原设备并检查是否有等待者。
  void mark_space_free(paddr_t, extent_len_t) final;

  // 确认已申请的区间，避免重复增加数据字节计数。
  void commit_space_used(paddr_t, extent_len_t) final;

  // 按分配器空闲量和在途预留决定能否接纳新需求。
  bool try_reserve_projected_usage(std::size_t) final;

  // 释放成功申请的预计数据字节额度。
  void release_projected_usage(size_t) final;

  // 唤醒检查不等待整段清理，醒来后仍须在预留时重新核算其他在途需求。
  bool should_block_io_on_clean() const final {
    return false;
  }

  // 按包含日志区域的容量报告判断设备是否触发写入保护。
  bool is_storage_full() const final {
    auto st = get_stat();
    // 尚未取得容量时不据此判满。
    if (st.total == 0) {
      return false;
    }
    // Failsafe limit: full once the used fraction reaches the same ratio
    // classic uses for its failsafe check (osd_failsafe_full_ratio, default
    // 0.97), i.e. free fraction drops below (1 - ratio).
    // 读取与其他存储路径共用的满盘保护比例。
    const double failsafe_full_ratio =
      crimson::common::get_failsafe_full_ratio();
    // 仅剩余字节严格低于计算出的保留量时触发，等于该值时仍返回假。
    return st.available < st.total * (1.0 - failsafe_full_ratio);
  }

  // 没有可供后台整段回收的候选。
  bool can_clean_space() const final {
    return false;
  }

  // 常规调度也无需启动分段清理任务。
  bool should_clean_space() const final {
    return false;
  }

  // 统一接口立即完成，不产生额外可用空间。
  clean_space_ret clean_space() final;

  // 返回管理器组覆盖的设备号，供分层请求路由使用。
  const std::set<device_id_t>& get_device_ids() const final {
    return rb_group->get_device_ids();
  }

  // 以设备内字节偏移解释物理块地址。
  backend_type_t get_backend_type() const final {
    return backend_type_t::RANDOM_BLOCK;
  }

  // 不搬迁整段，因此不需要跨层回收预算。
  std::size_t get_reclaim_size_per_cycle() const final {
    return 0;
  }

#ifdef UNIT_TESTS_BUILT
  void prefill_fragmented_devices() final {
    LOG_PREFIX(RBMCleaner::prefill_fragmented_devices);
    SUBDEBUG(seastore_cleaner, "");
    auto rbs = rb_group->get_rb_managers();
    for (auto p : rbs) {
      p->prefill_fragmented_device();
    }
  }
#endif

  // 按物理地址中的设备号查找对应的块管理器。
  RandomBlockManager* get_rbm(paddr_t paddr) {
    auto rbs = rb_group->get_rb_managers();
    // 逐台比对设备号，未命中时返回空指针。
    for (auto p : rbs) {
      if (p->get_device_id() == paddr.get_device_id()) {
	return p;
      }
    }
    return nullptr;
  }

  // 向组内首个管理器申请一段连续空间。
  paddr_t alloc_paddr(extent_len_t length) {
    // TODO: implement allocation strategy (dirty metadata and multiple devices)
    auto rbs = rb_group->get_rb_managers();
    // 只尝试首台设备，失败时原样返回空地址。
    auto paddr = rbs[0]->alloc_extent(length);
    // 取得地址时即累计申请长度，后续确认不再重复计量。
    if (paddr != P_ADDR_NULL) {
      stats.used_bytes += length;
    }
    return paddr;
  }

  // 带位置提示申请可由多个物理区间组成的空间。
  std::list<alloc_paddr_result> alloc_paddrs(
    extent_len_t length, paddr_t hint) {
    // TODO: implement allocation strategy (dirty metadata and multiple devices)
    auto rbs = rb_group->get_rb_managers();
    // 同样只使用首个管理器，是否能拆分由底层分配器决定。
    auto ret = rbs[0]->alloc_extents(length, hint);
    // 非空结果按请求总长记一次账，不能按返回的区间数重复累加。
    if (!ret.empty()) {
      stats.used_bytes += length;
    }
    return ret;
  }

  // 按设备累加数据区和专用日志区的字节容量。
  size_t get_total_bytes() const {
    auto rbs = rb_group->get_rb_managers();
    size_t total = 0;
    // 每台设备的数据区大小不含日志，因此两者分别相加。
    for (auto p : rbs) {
      total += p->get_size();
      total += p->get_journal_size();
    }
    return total;
  }

  // 汇总所有设备不能分配给普通数据的日志字节数。
  size_t get_journal_bytes() const {
    auto rbs = rb_group->get_rb_managers();
    size_t total = 0;
    // 各设备按自身布局报告日志区长度。
    for (auto p : rbs) {
      total += p->get_journal_size();
    }
    return total;
  }

  // Allocator-view used bytes across all RBM devices (data section only).
  // 按各设备分配器的空闲块数反推已占用的数据字节。
  uint64_t get_allocator_used_bytes() const {
    uint64_t used = 0;
    // 先在各自设备内换算字节，再汇总不同块大小的设备。
    for (auto *rbm : rb_group->get_rb_managers()) {
      uint64_t data = rbm->get_size();
      // 空闲块数先扩展到宽整数，再乘该设备的块长。
      uint64_t free = static_cast<uint64_t>(rbm->get_free_blocks())
                     * rbm->get_block_size();
      // 若空闲量达到或超过数据容量，按零占用计以防下溢。
      used += (data > free) ? (data - free) : 0;
    }
    return used;
  }

  // Used bytes for statfs and metrics; stats.used_bytes until the allocator
  // is populated at mount.
  // 空间扫描结束前使用恢复计数，就绪后改读分配器实际占用。
  uint64_t get_used_bytes() const {
    return background_callback->is_ready()
         ? get_allocator_used_bytes() : stats.used_bytes;
  }

  // Testing interfaces

  bool check_usage(bool has_cold_tier) final;

  bool check_usage_is_empty() const final {
    // TODO
    return true;
  }

private:
  bool equals(const RBMSpaceTracker &other) const;

  // 存储实例索引用于区分来自不同设备组的统计。
  store_index_t store_index;
  // 保留构造时传入的详细跟踪选项。
  const bool detailed;
  // 标记该设备组是否位于冷层。
  const bool is_cold;
  // 独占本层随机块管理器组，分配和归还都经由组内设备。
  RBMDeviceGroupRef rb_group;
  // 借用反向映射服务，设备组不拥有映射树。
  BackrefManager &backref_manager;
  // 借用逻辑地址映射服务，与分片事务管理器共享。
  LBAManager &lba_manager;

  struct {
    /**
     * used_bytes
     *
     * Bytes occupied by live extents
     */
    // 扫描和申请地址时累计的数据字节，释放时扣除，不含专用日志区。
    uint64_t used_bytes = 0;

    /**
     * projected_used_bytes
     *
     * Sum of projected bytes used by each transaction between throttle
     * acquisition and commit completion.  See reserve_projected_usage()
     */
    // 在途请求成功预留且尚未归还的数据字节。
    uint64_t projected_used_bytes = 0;
  } stats;

  seastar::metrics::metric_group metrics;
  void register_metrics();

  // 由上层注入的事务接口，生命周期由事务管理器负责。
  ExtentCallbackInterface *extent_callback = nullptr;
  // 提供挂载就绪状态和等待请求的唤醒入口。
  BackgroundListener *background_callback = nullptr;
};
}

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::os::seastore::segment_info_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::segments_info_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::AsyncCleaner::stat_printer_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::JournalTrimmerImpl::stat_printer_t> : fmt::ostream_formatter {};
#endif
