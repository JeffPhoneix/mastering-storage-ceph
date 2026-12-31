/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2023 IBM, Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */
#pragma once

#include <algorithm> // for std::max()
#include <functional>
#include <iomanip>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <optional>
#include <ranges>

#include "metareqid_t.h"
#include "common/ceph_time.h"
#include "include/cephfs/types.h" // for mds_gid_t

class Context;

// NB! The order of the states in the enum is important!
// There are places in the code that aggregate multiple states
// via min or max, depending on the task.
// The order of states represents the natural lifecycle
// of a set and its members, this is specifically important
// for the active states.
// 枚举值同时用于线上编码和进度比较，调整顺序会改变跨成员汇总结果。
enum QuiesceState: uint8_t {
  // 默认占位值，不能作为有效根状态上报。
  QS__INVALID,

  // these states are considered "active"
  // 仍需各参与者确认静默，也是活动状态的下界。
  QS_QUIESCING, QS__ACTIVE = QS_QUIESCING,
  // 已达成静默，仍须保持底层请求。
  QS_QUIESCED,
  // 正在解除静默，仍受集合过期时间约束。
  QS_RELEASING,

  // the below states are all terminal, or "inactive"
  // 正常释放是第一个终态，不再参与活动集合的根汇总。
  QS_RELEASED, QS__TERMINAL = QS_RELEASED,
  // the below states are all about types of failure
  // 静默期限耗尽或无法确认持续持有时进入过期状态。
  QS_EXPIRED, QS__FAILURE = QS_EXPIRED,

  // 执行静默失败，领导者可据任一参与者的失败推进集合。
  QS_FAILED,

  // the below states aren't allowed for roots, only for sets
  // 集合取消包括排除最后一个成员，根报告不得使用此值及以上状态。
  QS_CANCELED, QS__SET_ONLY = QS_CANCELED,
  // 至少一个成员未在自己的静默时限内达成目标。
  QS_TIMEDOUT,

  // 求最小成员状态时的初始上界，不能作为实际状态。
  QS__MAX,
};

template <class CharT, class Traits>
static std::basic_ostream<CharT, Traits>&
operator<<(std::basic_ostream<CharT, Traits>& os, const QuiesceState& qs)
{
  switch (qs) {
  case QS__INVALID:
    return os << "QS__INVALID";
  case QS_QUIESCING:
    return os << "QS_QUIESCING";
  case QS_QUIESCED:
    return os << "QS_QUIESCED";
  case QS_RELEASING:
    return os << "QS_RELEASING";
  case QS_RELEASED:
    return os << "QS_RELEASED";
  case QS_FAILED:
    return os << "QS_FAILED";
  case QS_CANCELED:
    return os << "QS_CANCELED";
  case QS_TIMEDOUT:
    return os << "QS_TIMEDOUT";
  case QS_EXPIRED:
    return os << "QS_EXPIRED";
  default:
    return os << "!Unknown quiesce state! (" << (int)qs << ")";
  }
};

inline const char * quiesce_state_name(QuiesceState state) {
  switch (state) {
  case QS__INVALID:
    return "<invalid>";
  case QS_QUIESCING:
    return "QUIESCING";
  case QS_QUIESCED:
    return "QUIESCED";
  case QS_RELEASING:
    return "RELEASING";
  case QS_RELEASED:
    return "RELEASED";
  case QS_FAILED:
    return "FAILED";
  case QS_CANCELED:
    return "CANCELED";
  case QS_TIMEDOUT:
    return "TIMEDOUT";
  case QS_EXPIRED:
    return "EXPIRED";
  default:
    return "<unknown>";
  }
}

// Since MDS clock is not syncrhonized, and the quiesce db has to be replicated,
// we measure all events in the quiesce database relative to the database age.
// The age of the database is just large enough to have earliest events carry
// a non-negative age stamp.
// This is sufficient because we only care to honor the timeouts that are relative
// to the other recorded database events.
// This approach also relieves us from storing or transfering absolute time stamps:
// every client can deduce the lower boundary of event's absolute time given the 
// message roundrip timing - if they bother enough. Otherwise, they can just subtract
// the received database age from now() and get their own absolute time reference.

// 各节点用本地粗粒度实时时钟推算数据库年龄，不直接比较节点间的绝对时刻。
using QuiesceClock = ceph::coarse_real_clock;
// 本机时间点用于记录截止时刻和推算数据库起点。
using QuiesceTimePoint = QuiesceClock::time_point;
// 无符号纳秒时长用于相对年龄、超时和剩余时间。
using QuiesceTimeInterval = QuiesceClock::duration;
// 集合标识用于索引数据库记录及其等待队列。
using QuiesceSetId = std::string;
// 同一根字符串可同时出现在多个集合，交给代理前按键合并。
using QuiesceRoot = std::string;
// 集合版本取自最近修改它的数据库版本序号。
using QuiesceSetVersion = uint64_t;

namespace QuiesceInterface {
  // 按守护进程全局编号区分成员实例。
  using PeerId = mds_gid_t;
}

// 数据库进度由成员映射任期和集合变更序号共同确定。
struct QuiesceDbVersion {
  // 先按 MDSMap 版本区分不同成员视图。
  epoch_t epoch = 0;
  // 同一任期内用此序号比较复制进度，零可用于探询对端。
  QuiesceSetVersion set_version = 0;
  // 默认按字段声明顺序比较，任期优先于变更序号。
  auto operator<=>(QuiesceDbVersion const& other) const = default;
  // 加法原地推进序号并返回自身引用，任期保持不变。
  QuiesceDbVersion& operator+(unsigned int delta) {
    set_version += delta;
    return *this;
  }
};

// 与整数比较时只检查变更序号，不校验成员任期。
inline auto operator==(int const& set_version, QuiesceDbVersion const& db_version)
{
  return db_version.set_version == (QuiesceSetVersion)set_version;
}

template <class CharT, class Traits>
static std::basic_ostream<CharT, Traits>&
operator<<(std::basic_ostream<CharT, Traits>& os, const QuiesceDbVersion& dbv)
{
  return os << "(" << dbv.epoch << ":" << dbv.set_version << ")";
}

struct QuiesceTimeIntervalSec {
  const QuiesceTimeInterval interval;
  QuiesceTimeIntervalSec(const QuiesceTimeInterval &interval) : interval(interval) {}
};

template <class CharT, class Traits>
static std::basic_ostream<CharT, Traits>&
operator<<(std::basic_ostream<CharT, Traits>& os, const QuiesceTimeIntervalSec& sec)
{
  using std::chrono::duration_cast;
  using dd = std::chrono::duration<double>;
  const auto precision = os.precision();
  const auto flags = os.flags();

  os
    << std::fixed
    << std::setprecision(1)
    << duration_cast<dd>(sec.interval).count()
    << std::setprecision(precision);

  os.flags(flags);
  return os;
}

// 集合和根共用这份记录，接管者可据数据库年龄继续计时。
struct RecordedQuiesceState {
  // 保存最近一次记下的协议状态。
  QuiesceState state;
  // 记录进入状态时的数据库年龄，当前年龄减去它才是持续时间。
  QuiesceTimeInterval at_age;

  // 参与状态判断时只取枚举值，忽略时间。
  operator QuiesceState() {
    return state;
  }

  // 仅在状态改变时更新计时起点，并告知调用者是否发生变化。
  bool update(const QuiesceState &state, const QuiesceTimeInterval &at_age) {
    // 重复报告同一状态不能借此延长成员的静默时限。
    if (state != this->state) {
      this->state = state;
      this->at_age = at_age;
      return true;
    }
    // 未发生转换时调用方无需为该报告提升版本。
    return false;
  }

  // 从已知状态和相对时间恢复一条完整记录。
  RecordedQuiesceState(QuiesceState state, QuiesceTimeInterval at_age) : state(state), at_age(at_age) {}
  // 缺省记录从无效状态开始，首次有效转换时再记时。
  RecordedQuiesceState() : RecordedQuiesceState (QS__INVALID, QuiesceTimeInterval::zero()) {}
  // 复制或移动时保留原始年龄，不能以本机接收时间重置。
  RecordedQuiesceState(RecordedQuiesceState const&) = default;
  RecordedQuiesceState(RecordedQuiesceState &&) = default;
  RecordedQuiesceState& operator=(RecordedQuiesceState const&) = default;
  RecordedQuiesceState& operator=(RecordedQuiesceState &&) = default;
};

template <class CharT, class Traits>
static std::basic_ostream<CharT, Traits>&
operator<<(std::basic_ostream<CharT, Traits>& os, const RecordedQuiesceState& rstate)
{
  return os << rstate.state;
}

/// @brief  `QuiesceSet` is the only record type in the quiesce database
///         It encodes sufficient information to have the db taken over by
///         a new manager and correctly decide on the next state transition.
// 一条集合记录包含独立版本、阶段、时限和成员，供领导者接管后继续推进。
struct QuiesceSet {
  /// @brief  A member of a set represents a single root this set wants quiesced
  ///         It carries the information about the current known state of this root
  ///         and whether it got excluded from this set.
  ///         It's possible that holding on to excluded members is an overkill.
  // 记录某个根在本集合中的进度，同名根在其它集合可有不同阶段。
  struct MemberInfo {
    // 成员进入静默中的时间决定它自己的超时起点。
    RecordedQuiesceState rstate;
    // 排除后仍保留条目，但汇总进度和生成代理视图时跳过。
    bool excluded = false;
    // 指定初始阶段和年龄时默认让成员参与集合。
    MemberInfo(QuiesceState state, QuiesceTimeInterval at_age)
        : rstate(state, at_age)
        , excluded(false)
    {
    }
    // 新加入的根从加入时刻开始等待静默。
    MemberInfo(QuiesceTimeInterval at_age)
        : MemberInfo(QS_QUIESCING, at_age)
    {
    }
    // 默认成员尚无有效状态，复制或移动会连同排除标志一起保留。
    MemberInfo() = default;
    MemberInfo(MemberInfo const& o) = default;
    MemberInfo(MemberInfo &&) = default;
    MemberInfo& operator=(MemberInfo const& o) = default;
    MemberInfo& operator=(MemberInfo &&) = default;

    // 用顺序判断尚未达成静默，未初始化的占位值也小于该界限。
    bool is_quiescing() const { return rstate.state < QS_QUIESCED; }
    // 从过期开始的状态均属于失败范围。
    bool is_failed() const { return rstate.state >= QS__FAILURE; }
  };
  
  /// @brief  The db version when this set got modified last
  // 用于条件更新和按对端确认版本筛选待复制集合。
  QuiesceSetVersion version = 0;
  /// @brief  The last recorded state change of this set
  // 集合进度与单个根分开记录，释放时可保留静默开始的年龄。
  RecordedQuiesceState rstate;
  /// @brief  How much time to give every new member to reach the quiesced state
  ///         By default the value is zero. It means that new sets which don't
  ///         have this field explicitly updated will immediately reach QS_TIMEDOUT.
  // 各成员独立套用这段预算，零值不会为新成员留出等待时间。
  QuiesceTimeInterval timeout = QuiesceTimeInterval::zero();
  /// @brief  How much time to allow the set to spend in QS_QUIESCED or QS_RELEASING states
  ///         The expiration timer is reset every time a successful await is executed
  ///         on a QS_QUIESCED set.
  // 保持静默和释放共用过期预算，成功等待静默可刷新起点。
  QuiesceTimeInterval expiration = QuiesceTimeInterval::zero();
  // 每个根在同一集合内只有一条成员记录。
  using Members = std::unordered_map<QuiesceRoot, MemberInfo>;
  // 保留被排除的根，重新纳入时由管理器重置进度。
  Members members;

  /// @brief The effective state of a member is just a max of its parent set state and its own state
  ///        The exception is when the set is releasing: we want to consider any ack from peers
  ///        that confirms quiesced state of the member to be treated as RELEASED.
  /// @param member_state the reported state of the member
  /// @return the effective member state
  // 将对端报告按当前集合所处阶段解释为本集合的成员进度。
  QuiesceState get_effective_member_state(QuiesceState reported_state) const
  {
    // 本集合正在释放时，同一根仍可能因其它集合的要求保持静默。
    if (is_releasing()) {
      // 从已静默到已释放均可满足本集合的释放判定，失败值不能折算成成功。
      if (reported_state >= QS_QUIESCED && reported_state <= QS_RELEASED) {
        return QS_RELEASED;
      }
    }
    // 已静默集合收到较早进度时允许回退，重新等待成员确认。
    if (is_quiesced() && reported_state < QS_QUIESCED) {
      // we need to change back to quiescing
      return QS_QUIESCING;
    }
    // 通常取较后阶段，避免较早的报告覆盖集合已有进度。
    return std::max(reported_state, rstate.state);
  }

  /// @brief The requested state of a member is what we send to the agents for 
  ///        executing the quiesce protocol. This state is deliberately reduced
  ///        to provoke clients to ack back and thus confirm their current state
  /// @param set_state the state of the set this member is from
  /// @return the effective member state
  // 将集合进度转换成代理应执行的目标，促使已完成的根显式回报。
  QuiesceState get_requested_member_state() const
  {
    // 终态不再降为进行中状态。
    if (rstate.state >= QS__TERMINAL) {
      return rstate.state;
    }
    // 即便集合已静默也下发建立静默的指令，便于区分确认与未完成。
    if (rstate.state <= QS_QUIESCED) {
      // request quiescing even if we are already quiesced
      return QS_QUIESCING;
    }
    // we can't have anything else unless the state enum was changed
    // which will have to be addressed here.
    // 活动状态中只剩释放阶段可走到这里。
    ceph_assert(rstate.state == QS_RELEASING);
    return QS_RELEASING;
  }

  // 排除无效占位和所有终态，释放中的集合仍需维护。
  bool is_active() const {
    return
      rstate.state > QS__INVALID
      && rstate.state < QS__TERMINAL;
  }

  // 根据最慢成员推导集合进度，释放中遇到已静默成员时保持释放阶段。
  QuiesceState next_state(QuiesceState min_member_state) const;

  // 判断是否尚未达到静默，使用前需注意无效初值也满足此比较。
  bool is_quiescing() const { return rstate.state < QS_QUIESCED; }
  // 已达成静默的集合可以接受正常释放。
  bool is_quiesced() const { return rstate.state == QS_QUIESCED; }
  // 释放阶段仍需汇总各根的释放进度。
  bool is_releasing() const { return rstate.state == QS_RELEASING; }
  // 只有正常释放终态才满足此条件，取消和过期均不算。
  bool is_released() const { return rstate.state == QS_RELEASED; }

  // 新集合从零版本和无效状态起步，副本转移保留完整成员记录。
  QuiesceSet() = default;
  QuiesceSet(QuiesceSet const &) = default;
  QuiesceSet(QuiesceSet &&) = default;
  QuiesceSet& operator=(QuiesceSet const &) = default;
  QuiesceSet& operator=(QuiesceSet &&) = default;
};

template <class CharT, class Traits>
static std::basic_ostream<CharT, Traits>&
operator<<(std::basic_ostream<CharT, Traits>& os, const QuiesceSet::MemberInfo& member)
{
  return os << (member.excluded ? "(excluded)" : "") << member.rstate;
}

template <class CharT, class Traits>
static std::basic_ostream<CharT, Traits>&
operator<<(std::basic_ostream<CharT, Traits>& os, const QuiesceSet& set)
{
  size_t active = 0, inactive = 0;

  for (auto && [_, m]: set.members) {
    if (m.excluded) {
      ++inactive;
    } else {
      ++active;
    }
  }

  return os << "q-set[" << set.rstate << " v:" << set.version << ", m:" << active << "/" << inactive
    << ", t:" << QuiesceTimeIntervalSec(set.timeout) << ", e:" << QuiesceTimeIntervalSec(set.expiration) << "]";
}

/// @brief QuiesceDbRequest is the only client interface to the database.
///        This structure alone should be capable of encoding the full variety
///        of different requests that can be submitted by the client.
// 一次请求同时描述成员操作、可选的版本约束和执行后的等待。
struct QuiesceDbRequest {
  /// @brief `RootsOp` should be considered together with the `roots` set below
  ///        to know the operation. Each name in the enum has two verbs: first
  ///        verb is for the case when `roots` is not empty, and the second is
  ///        for when `roots` is empty
  // 操作码与根表是否为空共同决定六种动作。
  enum RootsOp: uint8_t {
    // 非空时添加根，空时查询。
    INCLUDE_OR_QUERY,
    // 非空时排除指定根，空时取消集合。
    EXCLUDE_OR_CANCEL,
    // 非空时用新成员表重置，空时发起正常释放。
    RESET_OR_RELEASE,
    // 有效操作码的上界，校验时拒绝该值及以上编码。
    __INVALID
  };

  // 控制字内的独立标志位，读取时按位检查。
  enum Flags: uint8_t {
    // 零值表示没有附加标志。
    NONE = 0,
    // 请求详细信息的标志位，独立于根操作。
    VERBOSE = 1,
    // 标识独占选项，是否置位由调用方指定。
    EXCLUSIVE = 2,
  };

  // 将操作和标志映射到同一控制字，比较和编解码都使用整体值。
  struct Control {
    union {
      struct {
        // 根列表为空时同一操作码切换到对应的集合动作。
        RootsOp roots_op;
        // 多个选项可同时出现在标志字节中。
        Flags flags;
      };
      // 整个控制字作为一个无符号整数传输，未使用位也参与比较。
      uint64_t raw;
    };
    // 清零后默认操作为包含或查询，且没有附加选项。
    Control() : raw(0) {}
    // 先清零整个存储再写操作码，使其它位具有确定值。
    Control(RootsOp op) : raw(0) {
      roots_op = op;
    }
    // 比较全部控制位，不能只比较操作。
    bool operator==(const Control& other) const {
      return other.raw == raw;
    }
  };

  // 操作与选项由控制字统一保存，具体动作还取决于根表。
  Control control;

  /// @brief `set_id` is optional to allow for the following operations:
  ///         * including roots without providing a set id will generate a new set with a unique id
  ///           ** NB! the new set id will stored in this field by the db manager
  ///         * querying without a set id will return the full db
  ///         * cancelling without a set id will cancel all active sets
  // 省略标识时可新建集合、查询全部或取消全部，具体由根操作决定。
  std::optional<std::string> set_id;
  /// @brief When `if_version` provided, the request will only be executed
  ///        if the named set has exactly the version, otherwise ESTALE is returned
  ///        and no set modification is performed.
  ///        Requires a set_id.
  // 有值时要求版本精确匹配，零值与省略条件有别。
  std::optional<QuiesceSetVersion> if_version;
  /// @brief Updates the quiesce timeout of an active set.
  ///        Requires a set_id. Attempt to update an inactive set will result in EPERM
  // 提供时改写成员静默预算，省略则不通过此字段修改。
  std::optional<QuiesceTimeInterval> timeout;
  /// @brief Updates the quiesce expiration of an active set.
  ///        Requires a set_id. Attempt to update an inactive set will result in EPERM
  // 更新集合维持静默的时长，与单次等待期限分别计时。
  std::optional<QuiesceTimeInterval> expiration;
  /// @brief When `await` is non-null, then after performing other encoded operations
  ///        this request is put on the await queue of the given set.
  ///        The value of this member defines the await timeout.
  ///        Requires a set id. The result code is one of the following:
  ///         EPERM     - the set is not in one of the awaitable states:
  ///                     [QS_QUIESCING, QS_QUIESCED, QS_RELEASING, QS_RELEASED]
  ///         SUCCESS   - the set is currently QS_QUIESCED or QS_RELEASED.
  ///                     When an await is completed successfully for a QS_QUIESCED set,
  ///                     this set's quiesce expiration timer is reset.
  ///         EINTR     - the set had a change in members or in state
  ///         ECANCELED - the set was canceled
  ///         ETIMEDOUT - at least one of the set members failed to quiesce 
  ///                     within the configured quiesce timeout.
  ///                     OR the set is RELEASING and it couldn't reach RELEASED before it expired
  ///                     NB: the quiesce timeout is measured for every member separately
  ///                     from the moment that member is included.
  ///         EINPROGRESS - the time limit configured for this await call has elapsed 
  ///                     before the set changed state.
  // 单次等待期满可返回 EINPROGRESS，集合仍可继续推进。
  std::optional<QuiesceTimeInterval> await;
  // 同一次请求内重复的根只保留一份。
  using Roots = std::unordered_set<QuiesceRoot>;
  /// @brief `roots` help identify the wanted operation as well as providing
  ///        the actual roots to mutate the members of the set.
  // 空表也是动作编码的一部分，不能简单忽略。
  Roots roots;

  // 默认比较包含条件版本、各时间选项和完整根集合。
  bool operator==(const QuiesceDbRequest&) const = default;

  // 先验证动作范围和目标组合，集合当前状态由管理器执行时另查。
  bool is_valid() const {
    return control.roots_op < __INVALID && (
        // Everything goes if a set id is provided
        // 指定集合时通过此处的目标检查，后续仍可能因版本不符失败。
        set_id
        // or it's a new set creation, in which case the request should be including roots
        // 包含或重置根允许走创建分支，命令入口对重置另有约束。
        || includes_roots()
        // Otherwise, the allowed wildcard operations are: query and cancel all.
        // Also, one can't await a wildcard
        // 无目标的查询或取消不能附带等待、期限或版本条件。
        || ((is_cancel_all() || is_query()) && !await && !timeout && !expiration && !if_version)
    );
  }

  // 空根查询也可能修改时限，单独要求等待不计作这里的修改。
  bool is_mutating() const { return (control.roots_op != INCLUDE_OR_QUERY) || !roots.empty() || timeout || expiration; }
  // 未指名集合的空根取消覆盖全部活动集合。
  bool is_cancel_all() const { return !set_id && is_cancel(); }
  // 重置需要先排除新列表以外的旧根。
  bool excludes_roots() const { return is_exclude() || is_reset(); }
  // 重置还需加入新的根或重新启用已排除成员。
  bool includes_roots() const { return is_include() || is_reset(); }

  // 只有给出根时才向集合追加成员。
  bool is_include() const { return control.roots_op == INCLUDE_OR_QUERY && !roots.empty(); }
  // 同一操作码配空根表示查询，仍可附带时间选项。
  bool is_query() const { return control.roots_op == INCLUDE_OR_QUERY && roots.empty(); }
  // 指定要移出集合的根时执行局部排除。
  bool is_exclude() const { return control.roots_op == EXCLUDE_OR_CANCEL && !roots.empty(); }
  // 释放只指定集合，不携带替换成员表。
  bool is_release() const { return control.roots_op == RESET_OR_RELEASE && roots.empty(); }
  // 非空新表表示以其为准重新确定成员。
  bool is_reset() const { return control.roots_op == RESET_OR_RELEASE && !roots.empty(); }
  // 排除操作没有指定根时取消整个目标。
  bool is_cancel() const { return control.roots_op == EXCLUDE_OR_CANCEL && roots.empty(); }

  // 只提取详细信息位，不影响其它控制标志。
  bool is_verbose() const { return control.flags & Flags::VERBOSE; }
  // 独占选项与详细信息选项可分别检查。
  bool is_exclusive() const { return control.flags & Flags::EXCLUSIVE; }

  // 管理器遍历旧成员时据此决定哪些条目应标为排除。
  bool should_exclude(QuiesceRoot root) const {
    switch (control.roots_op) {
    // 添加和查询都不排除现有成员。
    case INCLUDE_OR_QUERY:
      return false;
    case EXCLUDE_OR_CANCEL:
      // 取消匹配所有旧成员，局部排除只匹配点名的根。
      return roots.empty() || roots.contains(root);
    case RESET_OR_RELEASE:
      // 重置排除新表以外的成员，空表释放保留原成员。
      return !roots.empty() && !roots.contains(root);
    // 未知动作无法确定成员去留，直接中止。
    default: ceph_abort("unknown roots_op"); return false;
    }
  }

  // 复用请求前清除上次配置，再让调用方填写本次动作。
  void reset(std::invocable<QuiesceDbRequest&> auto const &config)
  {
    // 同时清除目标和版本条件，避免对新集合沿用旧约束。
    set_id.reset();
    if_version.reset();
    // 三种时间预算独立可选，重置时全部撤销。
    timeout.reset();
    expiration.reset();
    await.reset();
    // 清空根和控制字便得到默认的无目标查询。
    roots.clear();
    control.raw = 0; // implies roots_op == INCLUDE_OR_QUERY;

    // 在干净的请求对象上同步执行配置函数。
    config(*this);
  }
  // 用空配置恢复缺省查询状态。
  void clear() {
    reset([](auto&r){});
  }

  // 对可直接构造根集合的输入保留转发语义。
  template<typename R = Roots>
  requires requires ( R&& roots) {
    Roots(std::forward<R>(roots));
  }
  void set_roots(RootsOp op, R&& roots) {
    // 动作和根表一起替换，保留已填入的集合条件和时间选项。
    control.roots_op = op;
    this->roots = Roots(std::forward<R>(roots));
  }

  // 对命令传来的列表等范围按迭代器收集并去重。
  template <std::ranges::range R>
  void set_roots(RootsOp op, const R& roots_range)
  {
    control.roots_op = op;
    this->roots = Roots(roots_range.begin(), roots_range.end());
  }

  // 将给定根编码为追加请求，空输入会成为查询。
  template <typename R = Roots>
  void include_roots(R&& roots)
  {
    set_roots(INCLUDE_OR_QUERY, std::forward<R>(roots));
  }

  // 将指定根编码为排除请求，空输入会成为取消。
  template <typename R = Roots>
  void exclude_roots(R&& roots)
  {
    set_roots(EXCLUDE_OR_CANCEL, std::forward<R>(roots));
  }

  // 显式清空根表，使重置或释放操作码表示正常释放。
  void release() {
    set_roots(RESET_OR_RELEASE, {});
  }

  // 用给定根表表达重置，调用方需避免误传空表。
  template <typename R = Roots>
  void reset_roots(R&& roots)
  {
    set_roots(RESET_OR_RELEASE, std::forward<R>(roots));
  }

  // 取消沿用当前集合标识，省略标识即为全量取消。
  void cancel()
  {
    set_roots(EXCLUDE_OR_CANCEL, {});
  }

  // 查询指定集合时先清掉原请求的修改与等待条件。
  template <typename S = std::string>
  void query(S&& set_id) {
    reset([set_id](auto &r){
      r.set_id = std::forward<S>(set_id);
    });
  }

  const char * op_string() const {
    switch (control.roots_op) {
    case INCLUDE_OR_QUERY:
      return roots.empty() ? "query" : "include";
    case EXCLUDE_OR_CANCEL:
      return roots.empty() ? "cancel" : "exclude";
    case RESET_OR_RELEASE:
      return roots.empty() ? "release" : "reset";
    default:
      return "<unknown>";
    }
  }


  // 默认构造使用空根和零控制字，复制或移动保留请求选项。
  QuiesceDbRequest() {}
  QuiesceDbRequest(const QuiesceDbRequest &) = default;
  QuiesceDbRequest(QuiesceDbRequest &&) = default;
  // 配置式构造与复用已有请求遵循相同的初始化顺序。
  QuiesceDbRequest(std::invocable<QuiesceDbRequest&> auto const &config) {
    reset(config);
  }
};

template <class CharT, class Traits>
static std::basic_ostream<CharT, Traits>&
operator<<(std::basic_ostream<CharT, Traits>& os, const QuiesceDbRequest& req)
{
  os << "q-req[" << req.op_string();

  if (req.set_id) {
    os << " \"" << *req.set_id << "\"";
  }

  if (req.if_version) {
    os << " ?v:" << *req.if_version;
  }

  if (req.await) {
    os << " a:" << QuiesceTimeIntervalSec(*req.await);
  }

  return os << " roots:" << req.roots.size() << "]";
}

/// @brief  A `QuiesceDbListing` represents a subset of the database, up to
///         a full database. The contents of the listing is decided by the leader
///         based on the acks it got from every given replica: the update will
///         contain all sets that have their version > than the last acked by the peer.
// 在成员间传递数据库全量或增量记录，也承载命令返回的集合视图。
struct QuiesceDbListing {
  // 记录生成清单时的数据库版本，空清单也可携带版本。
  QuiesceDbVersion db_version = {0, 0};
  /// @brief  Crucially, the precise `db_age` must be included in every db listing
  ///         This data is used by all replicas to update their calculated DB TIME ZERO.
  ///         All events in the database are measured relative to the DB TIME ZERO
  // 接收方用本机当前时间减去该年龄推算数据库起点。
  QuiesceTimeInterval db_age = QuiesceTimeInterval::zero();
  // 按标识携带整条集合记录，增量清单中缺席不代表删除。
  std::unordered_map<QuiesceSetId, QuiesceSet> sets;

  // 复用清单前同时撤销旧版本、时间基准和集合内容。
  void clear() {
    db_version = {0, 0};
    db_age = QuiesceTimeInterval::zero();
    sets.clear();
  }

  // 仅指定任期时将序号置零，可用于领导者向成员探询状态。
  QuiesceDbListing(epoch_t epoch) : db_version {epoch, 0} {}
  // 默认清单没有记录，复制或移动时保留版本及年龄。
  QuiesceDbListing() = default;
  QuiesceDbListing(QuiesceDbListing const&) = default;
  QuiesceDbListing(QuiesceDbListing &&) = default;
  QuiesceDbListing& operator=(QuiesceDbListing const&) = default;
  QuiesceDbListing& operator=(QuiesceDbListing &&) = default;
};

template <class CharT, class Traits>
static std::basic_ostream<CharT, Traits>&
operator<<(std::basic_ostream<CharT, Traits>& os, const QuiesceDbListing& dbl)
{
  size_t active = 0, inactive = 0;

  for (auto&& [_, s] : dbl.sets) {
    if (s.is_active()) {
      ++active;
    } else {
      ++inactive;
    }
  }

  return os << "q-db[v:" << dbl.db_version << " sets:" << active << "/" << inactive << "]";
}

// 给数据库清单附上来源，接管时可据此区分不同成员的答复。
struct QuiesceDbPeerListing {
  // 发送清单的守护进程全局编号。
  QuiesceInterface::PeerId origin;
  // 同一载荷既可传送更新，也可携带接管所需的数据库记录。
  QuiesceDbListing db;
};

template <class CharT, class Traits>
static std::basic_ostream<CharT, Traits>&
operator<<(std::basic_ostream<CharT, Traits>& os, const QuiesceDbPeerListing& dbl)
{
  return os << dbl.db << " from " << dbl.origin;
}

/// @brief  `QuiesceMap` is a root-centric representation of the quiesce database
///         It lists roots with their effective states as of particular version.
///         Additionally, the same structure is used by the peers when reporting
///         actual roots states which are different from what the DB version encodes
// 将多个集合投影为按根合并的指令，反向使用时只列状态差异。
struct QuiesceMap {
  // 标明指令或差异对应的数据库版本，空根表仍可确认版本。
  QuiesceDbVersion db_version;
  // 同一条目在下行表示目标，在上行表示本机实际进度。
  struct RootInfo {
    // 多集合共享根时下发较早阶段，有静默需求就不能提前释放。
    QuiesceState state;
    // 根的剩余纳秒数，合并多个要求时使用最长预算。
    QuiesceTimeInterval ttl = QuiesceTimeInterval::zero();
    // 允许根报告过期或失败，拒绝无效值和集合专属的取消、超时。
    bool is_valid() const { return state > QS__INVALID && state < QS__SET_ONLY; }
    // 默认条目尚无有效报告，使用前需要填入状态。
    RootInfo() : RootInfo(QS__INVALID) {}
    // 仅提供状态时剩余时间默认为零。
    RootInfo(QuiesceState state) : RootInfo(state,QuiesceTimeInterval::zero()) {}
    // 同时记录状态和剩余时间，供代理换算本机截止点。
    RootInfo(QuiesceState state, QuiesceTimeInterval ttl)
        : state(state)
        , ttl(ttl)
    {
    }
    // 比较根信息时连剩余时间也必须相同。
    inline bool operator==(const RootInfo& other) const {
      return state == other.state && ttl == other.ttl;
    }

    // 复制或移动条目时状态和剩余预算一起传递。
    RootInfo(RootInfo const&) = default;
    RootInfo(RootInfo &&) = default;
    RootInfo& operator=(RootInfo const&) = default;
    RootInfo& operator=(RootInfo &&) = default;
  };
  // 用根标识合并来自不同集合的请求。
  using Roots = std::unordered_map<QuiesceRoot, RootInfo>;
  // 下发时保存目标根，回复时未列出的根按请求状态解释。
  Roots roots;
  // 清空差异时一并清除旧版本，防止误确认旧视图。
  void clear() {
    db_version = {0, 0};
    roots.clear();
  }

  // 默认空表不关联任何有效版本。
  QuiesceMap() : db_version({0, 0}), roots() { }
  // 先指定版本再收集差异，允许最终没有任何差异。
  QuiesceMap(QuiesceDbVersion db_version) : db_version(db_version), roots() { }
  // 具名右值参数在初始化列表中按左值使用，此处复制根表。
  QuiesceMap(QuiesceDbVersion db_version, Roots &&roots) : db_version(db_version), roots(roots) { }
  // 从已有根表复制出与指定版本对应的视图。
  QuiesceMap(QuiesceDbVersion db_version, Roots const& roots) : db_version(db_version), roots(roots) { }

  // 整体复制或移动保持版本与根表配对。
  QuiesceMap(QuiesceMap const&) = default;
  QuiesceMap(QuiesceMap &&) = default;
  QuiesceMap& operator=(QuiesceMap const&) = default;
  QuiesceMap& operator=(QuiesceMap &&) = default;
};

template <class CharT, class Traits>
static std::basic_ostream<CharT, Traits>&
operator<<(std::basic_ostream<CharT, Traits>& os, const QuiesceMap& map)
{

  size_t active = 0, inactive = 0;

  for (auto&& [_, r] : map.roots) {
    if (r.state < QS__TERMINAL) {
      ++active;
    } else {
      ++inactive;
    }
  }

  return os << "q-map[v:" << map.db_version << " roots:" << active << "/" << inactive << "]";
}

// 将代理差异与来源绑定，供领导者分别维护各参与者的确认进度。
struct QuiesceDbPeerAck {
  // 标识实际回报的成员，供管理器检查其是否仍在成员表内。
  QuiesceInterface::PeerId origin;
  // 版本及与该版本目标不同的根，空差异也能推进确认版本。
  QuiesceMap diff_map;

  // 支持先构造空消息载荷再解码，也可从已有确认复制或移动。
  QuiesceDbPeerAck() = default;
  QuiesceDbPeerAck(QuiesceDbPeerAck const&) = default;
  QuiesceDbPeerAck(QuiesceDbPeerAck &&) = default;
  // 将发送者与对应版本的差异表一起交给接收队列。
  QuiesceDbPeerAck(QuiesceInterface::PeerId origin, std::convertible_to<QuiesceMap> auto&& diff_map)
      : origin(origin)
      , diff_map(std::forward<QuiesceMap>(diff_map))
  {}

  // 替换确认时一并替换来源和差异。
  QuiesceDbPeerAck& operator=(QuiesceDbPeerAck const&) = default;
  QuiesceDbPeerAck& operator=(QuiesceDbPeerAck&&) = default;
};

template <class CharT, class Traits>
static std::basic_ostream<CharT, Traits>&
operator<<(std::basic_ostream<CharT, Traits>& os, const QuiesceDbPeerAck& ack)
{
  return os << "ack " << ack.diff_map << " from " << ack.origin;
}

// 对无符号时长作饱和加法，防止极长等待回绕为即将到期。
inline QuiesceTimeInterval interval_saturate_add(QuiesceTimeInterval lhs, QuiesceTimeInterval rhs)
{
  // assuming an unsigned time interval.
  // TODO: make this function generic and also saturate add signed values
  // 下面的溢出判据依赖无符号表示。
  assert(std::is_unsigned_v<QuiesceTimeInterval::rep>);

  QuiesceTimeInterval result = lhs + rhs;

  // the sum can't be smaller than either part
  // since we're working with an unsigned value
  // 回绕后的和小于操作数时用最大时长表示上限。
  if (result < lhs || result < rhs) {
    // this must have been an overflow
    return QuiesceTimeInterval::max();
  }

  return result;
};

// 从本机当前时间推算截止点，保留无限等待的饱和值。
inline QuiesceTimePoint interval_saturate_add_now(QuiesceTimeInterval interval) {
  return QuiesceTimePoint(interval_saturate_add(QuiesceClock::now().time_since_epoch(), interval));
};

namespace QuiesceInterface {
  /// @brief  A callback from the manager to the agent with an up-to-date root list
  ///         The map is mutable and will be used as synchronous agent ack if the return value is true
  // 返回真时管理器直接发送改写后的表，返回假时不代发确认。
  using AgentNotify = std::function<bool(QuiesceMap&)>;
  /// @brief  Used to send asyncrhonous acks from agents about changes to the root states
  ///         The transport layer should include sufficient information to know the sender of the ack
  // 代理另行提交带版本的根差异，返回码反映提交接口的结果。
  using AgentAck = std::function<int(QuiesceMap&&)>;
  /// @brief  Used by the leader to replicate the DB changes to its peers
  // 将数据库清单移交给指定全局编号的对端。
  using DbPeerUpdate = std::function<int(PeerId, QuiesceDbListing&&)>;

  // 用元数据请求号关联一次静默和后续取消。
  using RequestHandle = metareqid_t;
  /// @brief  Used by the agent to initiate an ongoing quiesce request for the given quiesce root
  ///         The context will be completed when the quiescing is achieved by this rank. The IO pause
  ///         should continue until the request is canceled.
  ///         Repeated requests for the same root should succeed, returning a _new_ request id;
  ///         the old context should be completed with an error EINTR, and the old request id should be invalidated.
  ///         If the root has already reached quiescence by the time the repeated request is submitted
  ///         then the new context should be immediately (syncrhonously) completed with success and then discarded.
  ///         Syncrhonous errors should be reported by completing the supplied context, and the return value
  ///         should be std::nullopt in such cases
  // 提交可同步完成上下文，调用者不能持有完成路径所需的锁。
  using RequestSubmit = std::function<std::optional<RequestHandle>(QuiesceRoot, Context*)>;
  /// @brief  Cancels the quiesce request. May be called at any time after the request got submitted
  // 以保存的请求号终止静默，句柄丢失时不能确认正常释放。
  using RequestCancel = std::function<int(const RequestHandle&)>;
};
