// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_READAHEAD_H
#define CEPH_READAHEAD_H

#include <list>
#include <vector>

#include "include/Context.h"
#include "include/common_fwd.h"
#include "common/ceph_mutex.h"

// 统计读段观察与预读决策，单次批量更新可以观察多个读段。
enum {
  l_readahead_first = 26000,
  l_readahead_observes,     // reads observed by readahead state
  l_readahead_resets,       // non-sequential reads that reset RA state
  l_readahead_sequential,   // consecutive (offset == last_pos) reads
  l_readahead_issued,       // readahead extents issued
  l_readahead_issued_bytes, // bytes of issued readahead extents
  l_readahead_last,
};

/**
   This class provides common state and logic for code that needs to perform readahead
   on linear things such as RBD images or files.
   Unless otherwise specified, all methods are thread-safe.

   Minimum and maximum readahead sizes may be violated by up to 50\% if alignment is enabled.
   Minimum readahead size may be violated if the end of the readahead target is reached.
 */
// 以线性字节位置预测下一段预读，实际拆分和提交由调用方完成。
class Readahead {
public:
  // 两项依次为起始字节偏移和字节长度。
  typedef std::pair<uint64_t, uint64_t> extent_t;

  // equal to UINT64_MAX
  // 用最大无符号值表示不另设文件末端限制。
  static const uint64_t NO_LIMIT = 18446744073709551615ULL;

  // 默认连续命中十次才尝试预读。
  Readahead();

  // 析构不等待异步请求，使用者须安排在途请求收尾。
  ~Readahead();

  /**
     Update state with new reads and return readahead to be performed.
     If the length of the returned extent is 0, no readahead should be performed.
     The readahead extent is guaranteed not to pass \c limit.

     Note that passing in NO_LIMIT as the limit and truncating the returned extent
     is not the same as passing in the correct limit, because the internal state
     will differ in the two cases.

     @param extents read operations since last call to update
     @param limit size of the thing readahead is being applied to
   */
  // 按输入顺序观察所有段，再按给定末端至多返回一个区间。
  extent_t update(const std::vector<extent_t>& extents, uint64_t limit);

  /**
     Update state with a new read and return readahead to be performed.
     If the length of the returned extent is 0, no readahead should be performed.
     The readahead extent is guaranteed not to pass \c limit.

     Note that passing in NO_LIMIT as the limit and truncating the returned extent
     is not the same as passing in the correct limit, because the internal state
     will differ in the two cases.

     @param offset offset of the read operation
     @param length length of the read operation
     @param limit size of the thing readahead is being applied to
   */
  // 记录单次读取并推进预测位置，返回长度为零时无需发请求。
  extent_t update(uint64_t offset, uint64_t length, uint64_t limit);

  /**
     Increment the pending counter.
   */
  // 提交前按实际在途请求数增加计数。
  void inc_pending(int count = 1);

  /**
     Decrement the pending counter.
     The counter must not be decremented below 0.
   */
  // 完成时扣除正数，最后一批完成者负责通知等待者。
  void dec_pending(int count = 1);

  /**
     Waits until the pending count reaches 0.
   */
  // 同步等待在途计数归零。
  void wait_for_pending();
  // 无在途请求时直接完成回调，否则把指针留待归零处理。
  void wait_for_pending(Context *ctx);

  /**
     Sets the number of sequential requests necessary to trigger readahead.
   */
  // 指定起点与上次读尾相接的次数门槛。
  void set_trigger_requests(int trigger_requests);

  /**
     Gets the minimum size of a readahead request, in bytes.
   */
  // 读取对齐及末端裁剪之前的长度下限。
  uint64_t get_min_readahead_size(void);

  /**
     Gets the maximum size of a readahead request, in bytes.
   */
  // 读取窗口增长时使用的字节上限。
  uint64_t get_max_readahead_size(void);

  /**
     Sets the minimum size of a readahead request, in bytes.
   */
  // 调整后续计算使用的最小窗口，不追补既有预读。
  void set_min_readahead_size(uint64_t min_readahead_size);

  /**
     Sets the maximum size of a readahead request, in bytes.
   */
  // 调整后续窗口上限，实际对齐后长度仍可变化。
  void set_max_readahead_size(uint64_t max_readahead_size);

  /**
     Sets the alignment units.
     If the end point of a readahead request can be aligned to an alignment unit
     by increasing or decreasing the size of the request by 50\% or less, it will.
     Alignments are tested in order, so larger numbers should almost always come first.
   */
  // 按优先顺序传入非零字节单位，空列表关闭对齐。
  void set_alignments(const std::vector<uint64_t> &alignments);

  /**
     Optional shared PerfCounters (e.g. Client's standalone "readahead" section).
     Null means counters are disabled.  Not owned by this object.
   */
  // 借用可选统计对象，传空指针关闭计数。
  void set_perf_counters(PerfCounters *l);

private:
  /**
     Records that a read request has been received.
     m_lock must be held while calling.
   */
  // 在状态锁内把读段并入连续流或重置预测。
  void _observe_read(uint64_t offset, uint64_t length);

  /**
     Computes the next readahead request.
     m_lock must be held while calling.
  */
  // 在状态锁内计算区间并记下下一轮触发点。
  extent_t _compute_readahead(uint64_t limit);

  // 累计相接次数达到此值才检查位置门槛。
  /// Number of sequential requests necessary to trigger readahead
  int m_trigger_requests;

  // 初始窗口与倍增窗口都会先套用此下限。
  /// Minimum size of a readahead request, in bytes
  uint64_t m_readahead_min_bytes;

  // 再应用上限，所以配置冲突时上限决定基础长度。
  /// Maximum size of a readahead request, in bytes
  uint64_t m_readahead_max_bytes;

  // 从前向后尝试，首个满足距离条件的单位生效。
  /// Alignment units, in bytes
  std::vector<uint64_t> m_alignments;

  // 保护观察、预测及配置快照，在途计数另行同步。
  /// Held while reading/modifying any state except m_pending
  ceph::mutex m_lock = ceph::make_mutex("Readahead::m_lock");

  // 跳读当前段不计入次数，从下一次相接开始累计。
  /// Number of consecutive read requests in the current sequential stream
  int m_nr_consec_read;

  // 首次触发用这些已连续读取的字节估算窗口。
  /// Number of bytes read in the current sequenial stream
  uint64_t m_consec_read_bytes;

  // 最近一次读段的末端开区间边界，初始为零。
  /// Position of the read stream
  uint64_t m_last_pos;

  // 已规划区间的末端，尚不能据此判定数据已读回。
  /// Position of the readahead stream
  uint64_t m_readahead_pos;

  // 上轮实际区间的中点，读尾达到该处即可续发。
  /// When readahead is already triggered and the read stream crosses this point, readahead is continued
  uint64_t m_readahead_trigger_pos;

  // 保存未对齐且未按文件尾裁剪的基础窗口，零表示需要初算。
  /// Size of the next readahead request (barring changes due to alignment, etc.)
  uint64_t m_readahead_size;

  // 由调用者按异步子请求配对增减，与逻辑预测段数可不同。
  /// Number of pending readahead requests, as determined by inc_pending() and dec_pending()
  int m_pending;

  // 串行化计数更新和归零摘取，等待者追加发生在解锁后。
  /// Lock for m_pending
  ceph::mutex m_pending_lock = ceph::make_mutex("Readahead::m_pending_lock");

  // 保存等待归零的回调指针，最后一次扣减时整批移出。
  /// Waiters for pending readahead
  std::list<Context *> m_pending_waiting;

  // 可选统计对象由外部维持寿命。
  /// Shared optional counters; not owned
  PerfCounters *m_logger = nullptr;
};

#endif
