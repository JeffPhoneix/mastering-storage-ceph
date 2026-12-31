// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>

#include <fmt/format.h>

namespace crimson::osd::scrub {

/**
 * preemption_data_t
 *
 * The preemption state of the chunk being scrubbed, and the 'budget' of
 * preemptions it is still allowed.
 *
 * A port of the classic OSD's PgScrubber::preemption_data_t, and used in
 * the same way:
 *
 * On the primary:
 * - reset() reloads the budget (osd_scrub_max_preemptions). Called when a
 *   scrub session starts, and whenever a chunk is completed. I.e. - the
 *   budget is per chunk, not per scrub session.
 * - adjust_parameters() is called at the start of each attempt at a chunk.
 *   If the previous attempt was preempted, the budget is charged, and the
 *   divisor to apply to the size of the chunk is doubled. The chunk is then
 *   marked as preemptable, as long as the budget is not exhausted.
 * - do_preempt() is called on behalf of a client write that targets the
 *   chunk, if the chunk is_preemptable(). The chunk is then abandoned, and
 *   re-tried (smaller).
 * - disable_and_test() is called once all the scrub maps of the chunk were
 *   collected. From that point on the chunk cannot be preempted.
 *
 * On a replica:
 * - force_preemptability() sets the state as instructed by the primary;
 * - do_preempt() is called when a replicated write targets the range being
 *   scanned.
 *
 * Unlike the classic implementation, no locking is required: all accesses
 * are made from the core the PG is assigned to.
 */
// 同一 PG 所属的执行分片串行访问这些字段，写路径和扫描回调之间无需额外互斥锁。
class preemption_data_t {
 public:
  /// the source of the per-chunk limit on the number of preemptions
  // 通过函数读取配置，使新块可采用更新后的抢占上限。
  using max_preemptions_fn_t = std::function<uint64_t()>;

  // 保存读取方式并取得初始次数，首次选区时再决定是否开放抢占。
  explicit preemption_data_t(max_preemptions_fn_t max_preemptions)
      : m_max_preemptions{std::move(max_preemptions)}
      , m_left{m_max_preemptions()}
  {}

  // 禁止复制或迁移，避免写路径和状态机操作不同的预算副本。
  preemption_data_t(const preemption_data_t&) = delete;
  preemption_data_t(preemption_data_t&&) = delete;

  // 本次尝试当前是否允许冲突写使其作废。
  [[nodiscard]] bool is_preemptable() const { return m_preemptable; }

  // 判断本次结果是否已失效，与还能否继续抢占分开记录。
  [[nodiscard]] bool was_preempted() const { return m_preempted; }

  /// the factor by which the size of the chunk should be reduced
  // 选区时用最大对象数除以此值，结果仍受最小块大小限制。
  [[nodiscard]] size_t chunk_divisor() const { return m_size_divisor; }

  /// the number of times the current chunk may still be preempted
  // 返回尚未扣减的次数，当前抢占在下次选区才记账。
  [[nodiscard]] uint64_t preemptions_left() const { return m_left; }

  /**
   * mark the chunk as preempted, if that is allowed.
   * \returns true if the chunk was not already marked, and is now.
   */
  // 在所属执行分片内尝试标记一次抢占。
  bool do_preempt()
  {
    // 已经作废或禁止抢占时返回假，不重复消耗预算。
    if (m_preempted || !m_preemptable) {
      return false;
    }
    // 只记录结果失效，主端写路径另行唤醒被阻塞的写。
    m_preempted = true;
    return true;
  }

  /// same as 'do_preempt()' but w/o checks (as once a replica
  /// was preempted, we cannot continue)
  // 任一副本报告未完成扫描即可否定整块，无需再检查本地许可。
  void replica_preempted() { m_preempted = true; }

  /// used by a replica to set preemptability state according to the Primary's
  /// request
  // 副本按主端消息设置本块许可，不自行按本地预算决定。
  void force_preemptability(bool is_allowed)
  {
    // 新请求不能沿用前一个块的抢占结果。
    m_preempted = false;
    m_preemptable = is_allowed;
  }

  /// close the 'preemption window', and report whether the chunk was
  /// preempted while that window was open
  // 主端收齐所有图时关闭新抢占并读取此前的结果。
  bool disable_and_test()
  {
    // 两个操作之间没有异步让出点，后续写只能看到已关闭的许可。
    m_preemptable = false;
    return m_preempted;
  }

  /// forget the current chunk, and reload the budget
  // 开始新会话或完成一块后重置整份预算。
  void reset()
  {
    // 下一次选区前先禁止抢占并清除旧结果。
    m_preemptable = false;
    m_preempted = false;
    // 在重置时重新读取每块允许的最大次数。
    m_left = m_max_preemptions();
    // 除数恢复为一，新块从配置的尺寸上限开始。
    m_size_divisor = 1;
  }

  /// to be called when starting a new attempt at a chunk
  // 主端每次选区前结算上次抢占并确定本次许可。
  void adjust_parameters()
  {
    // 只有被放弃的尝试才需扣减预算。
    if (m_preempted) {
      // 先清掉旧标记，避免下次重复扣减预算。
      m_preempted = false;
      // 扣完最后一次后本次重试不再让冲突写抢占。
      m_preemptable = adjust_left();
    } else {
      // 首次尝试只检查额度，不缩小区间。
      m_preemptable = are_preemptions_left();
    }
  }

 private:
  // 当前尝试是否允许写方抢占，收齐图后会关闭。
  bool m_preemptable{false};
  // 当前尝试是否已被任一端宣告失效。
  bool m_preempted{false};

  /// the number of preemptions allowed (per chunk) before we start blocking
  // 由所属 PG 提供配置读取函数。
  max_preemptions_fn_t m_max_preemptions;
  // 主端当前块剩余的可抢占次数。
  uint64_t m_left;
  // 每次有效扣减翻倍，控制下一次列举的对象数量上限。
  size_t m_size_divisor{1};

  // 配置为零时首轮就不开放抢占。
  bool are_preemptions_left() const { return m_left > 0; }

  // 在重试前扣一次额度，并返回扣减后是否仍能抢占。
  bool adjust_left()
  {
    // 预算耗尽时不再递减无符号值或扩大除数。
    if (m_left > 0) {
      --m_left;
      // 即便扣至零，最后一次重试也使用缩小后的上限。
      m_size_divisor *= 2;
    }
    // 判定依据是扣减后的剩余次数。
    return m_left > 0;
  }
};

}  // namespace crimson::osd::scrub

template <>
struct fmt::formatter<crimson::osd::scrub::preemption_data_t> {
  constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }

  template <typename FormatContext>
  auto format(const crimson::osd::scrub::preemption_data_t& pd,
              FormatContext& ctx) const
  {
    return fmt::format_to(
        ctx.out(), "preemptable:{} preempted:{} left:{} divisor:{}",
        pd.is_preemptable(), pd.was_preempted(), pd.preemptions_left(),
        pd.chunk_divisor());
  }
};
