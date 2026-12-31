// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <concepts>
#include <limits>
#include <optional>
#include <type_traits>
#include <vector>

#include <seastar/core/shared_future.hh>
#include <seastar/core/smp.hh>

#include "common/likely.h"
#include "crimson/common/errorator.h"
#include "crimson/common/utility.h"
#include "crimson/common/coroutine.h"

namespace crimson {

// 用 Seastar 分片号选择执行回调的 reactor。
using core_id_t = seastar::shard_id;
// 存储实例索引用于选取后端，与执行分片号分开传递。
using store_index_t = uint32_t;
// 存储分片号描述后端可在哪个 reactor 上使用。
using store_shard_t = uint32_t;
// 最大编号保留给尚未选定执行分片的状态。
static constexpr core_id_t NULL_CORE = std::numeric_limits<core_id_t>::max();
// 未指定存储实例时用独立哨兵，零已分配给元数据实例。
static constexpr store_index_t NULL_STORE_INDEX = std::numeric_limits<store_index_t>::max();
// 全局存储允许当前 reactor 直接访问，无需匹配固定分片号。
static constexpr store_shard_t GLOBAL_STORE = std::numeric_limits<store_shard_t>::max();
// 元数据存储固定使用索引零。
static constexpr store_index_t META_STORE_INDEX = 0;

/**
 * submit_to
 *
 * Transparently deal with vanilla and errorated futures
 */
// 将可调用对象移交目标分片，在调用方保留原有的错误类型约束。
auto submit_to(core_id_t core, auto &&f) {
  // 只推导调用结果类型，此处不会提前执行回调。
  using ret_type = decltype(f());
  // 带错误集合的 future 先转换成跨核接口能接收的基础类型。
  if constexpr (is_errorated_future_v<ret_type>) {
    // 移动捕获使回调的状态能存活到目标分片执行时。
    auto ret = seastar::smp::submit_to(
      core,
      [f=std::move(f)]() mutable {
	// 在目标分片调用一次，交出基础 future 供 Seastar 跟踪完成或异常。
	return f().to_base();
      });
    // 在提交端恢复原返回类型，调用方仍按声明的错误集合处理结果。
    return ret_type(std::move(ret));
  } else {
    // 普通返回值直接使用 Seastar 的跨核提交规则。
    return seastar::smp::submit_to(core, std::move(f));
  }
}

// 代理调用借用目标对象，调用者须保证对象活到目标分片完成访问。
template <typename Obj, typename Method, typename... Args>
auto proxy_method_on_core(
  core_id_t core, Obj &obj, Method method, Args&&... args) {
  // 将成员函数调用安排在指定分片，当前分片只准备参数。
  return crimson::submit_to(
    core,
    [&obj, method,
     // 实参先打包保存在闭包内，显式引用包装的对象仍需外部保活。
     arg_tuple=std::make_tuple(std::forward<Args>(args)...)]() mutable {
      // 在目标分片展开并移动参数，成员函数的异步结果继续向上传递。
      return apply_method_to_tuple(obj, method, std::move(arg_tuple));
    });
}

/**
 * invoke_on_all_seq
 *
 * Invokes f on each reactor sequentially, Caller may assume that
 * f will not be invoked concurrently on multiple cores.
 * f is copied here and is kept alive due to coroutine parameter copying.
 */
// 按值保存同一个回调实例，逐个分片执行而不让两次调用重叠。
template <typename F>
auto invoke_on_all_seq(F f) -> decltype(seastar::futurize_invoke(f)) {
  // 按当前 SMP 的分片集合迭代，前一次等待失败会中止后续遍历。
  for (auto core: seastar::this_smp_all_shards()) {
      // 等本轮回调完成再借出下一次引用，同步返回值也统一转成 future。
      co_await crimson::submit_to(core, [&f] { return seastar::futurize_invoke(f);});
  }
}

// 通信方向决定序号按哪一端的分片号隔离。
enum class crosscore_type_t {
  // 固定两端共用一条序列。
  ONE,   // from 1 to 1 core
  // 一个发送方分别为各目标编号，发往其他目标的消息不会造成缺号。
  ONE_N, // from 1 to n cores
  // 多个发送方独立编号，接收方按来源分别检查。
  N_ONE, // from n to 1 core
};

/**
 * smp_crosscore_ordering_t
 *
 * To preserve the event order from source to target core(s).
 */
// 每条来源到目标的路径只约束事件放行顺序，不等待前一事件的异步工作结束。
template <crosscore_type_t CTypeValue>
class smp_crosscore_ordering_t {
  // 两端固定时直接使用标量收发状态。
  static constexpr bool IS_ONE = (CTypeValue == crosscore_type_t::ONE);
  // 单源多目标时用目标分片号配对发送与接收状态。
  static constexpr bool IS_ONE_N = (CTypeValue == crosscore_type_t::ONE_N);
  // 多源单目标时按来源分开推进，来源之间没有全局顺序。
  static constexpr bool IS_N_ONE = (CTypeValue == crosscore_type_t::N_ONE);
  // 模板参数必须属于已实现的三种通信方向。
  static_assert(IS_ONE || IS_ONE_N || IS_N_ONE);

public:
  // 序号零表示尚未放行事件，首次提交取得一。
  using seq_t = uint64_t;

  // 固定路径只需初始化一个发送计数器。
  smp_crosscore_ordering_t() requires IS_ONE
    : out_seqs(0) { }

  // 多路径为每个可能的对端预留独立的计数器和等待状态。
  smp_crosscore_ordering_t() requires (!IS_ONE)
    : out_seqs(seastar::this_smp_shard_count(), 0),
      in_controls(seastar::this_smp_shard_count()) {}

  // 析构不主动补齐缺号，使用方需管理未结束的等待。
  ~smp_crosscore_ordering_t() = default;

  /*
   * Called by the original core to get the ordering sequence
   */

  // 固定发送端为下一次提交领取序号。
  seq_t prepare_submit() requires IS_ONE {
    return do_prepare_submit(out_seqs);
  }

  // PG 请求跨核前按目标分片取号，接收方用自身分片号选择同一条路径。
  seq_t prepare_submit(core_id_t target_core) requires IS_ONE_N {
    return do_prepare_submit(out_seqs[target_core]);
  }

  // 多个发送端各自只递增本分片对应的槽位。
  seq_t prepare_submit() requires IS_N_ONE {
    return do_prepare_submit(out_seqs[seastar::this_shard_id()]);
  }

  /*
   * Called by the target core to preserve the ordering
   */

  // 返回固定路径下一次可放行的序号，查询不会占号。
  seq_t get_in_seq() const requires IS_ONE {
    return in_controls.seq + 1;
  }

  // 当前目标只查看发给自己的序列进度。
  seq_t get_in_seq() const requires IS_ONE_N {
    return in_controls[seastar::this_shard_id()].seq + 1;
  }

  // 接收端须指定来源才能获知这条路径的下一序号。
  seq_t get_in_seq(core_id_t source_core) const requires IS_N_ONE {
    return in_controls[source_core].seq + 1;
  }

  // 固定路径仅在恰好轮到该事件时推进。
  bool proceed_or_wait(seq_t seq) requires IS_ONE {
    return in_controls.proceed_or_wait(seq);
  }

  // 目标分片检查自己的入站序列，失败时由调用方决定何时等待。
  bool proceed_or_wait(seq_t seq) requires IS_ONE_N {
    return in_controls[seastar::this_shard_id()].proceed_or_wait(seq);
  }

  // 同一接收端按来源隔离缺号，其他来源仍可推进。
  bool proceed_or_wait(seq_t seq, core_id_t source_core) requires IS_N_ONE {
    return in_controls[source_core].proceed_or_wait(seq);
  }

  // 固定路径共享本轮状态变更通知。
  seastar::future<> wait(seq_t seq) requires IS_ONE {
    return in_controls.wait(seq);
  }

  // 多目标场景只订阅当前目标的进度变化。
  seastar::future<> wait(seq_t seq) requires IS_ONE_N {
    return in_controls[seastar::this_shard_id()].wait(seq);
  }

  // 多来源场景只等待指定来源，醒来后仍须复查序号。
  seastar::future<> wait(seq_t seq, core_id_t source_core) requires IS_N_ONE {
    return in_controls[source_core].wait(seq);
  }

  // 主动唤醒所有来源的等待者，保留各自已通过的序号。
  void reset_wait() requires IS_N_ONE {
    // 各来源可能拥有不同的共享通知，逐个结束当前等待轮次。
    for (auto &in_control : in_controls) {
      in_control.reset_wait();
    }
  }

private:
  // 接收端把已放行的位置和等待下一次变化的通知放在一起。
  struct in_control_t {
    // 保存最后放行的序号，而非下一次期望值。
    seq_t seq = 0;
    // 同一轮中所有未轮到的事件共用一个承诺，空值表示尚无人等待。
    std::optional<seastar::shared_promise<>> pr_wait;

    // 只接纳紧邻的后继事件，不能跨过空缺。
    bool proceed_or_wait(seq_t in_seq) {
      // 提前到达和重复到达都会返回假，这里不单独消除重复消息。
      if (in_seq == seq + 1) {
        // 先发布新进度再通知，醒来的任务才能按更新后的序号判断。
        ++seq;
        // 唤醒当前整组等待者，其中可能只有一个能继续。
        reset_wait();
        return true;
      } else {
        // 未获放行时保持原进度，也不会自动把事件排入队列。
        return false;
      }
    }

    // 返回一次进度变化通知，调用方需自行保存事件并在醒来后重试。
    seastar::future<> wait(seq_t in_seq) {
      // 期望的后继应直接放行，否则可能等不到新的推进者。
      assert(in_seq != seq + 1);
      // 只有本轮首位等待者负责建立承诺。
      if (!pr_wait.has_value()) {
        pr_wait = seastar::shared_promise<>();
      }
      // 各自取得可等待的结果，不按请求的序号分别创建通知。
      return pr_wait->get_shared_future();
    }

    // 结束当前一轮等待，下一轮按需重新建承诺。
    void reset_wait() {
      // 没有等待者时无需创建或兑现任何通知。
      if (unlikely(pr_wait.has_value())) {
        // 兑现后丢弃已用承诺，避免下一次等待立即得到旧结果。
        pr_wait->set_value();
        pr_wait = std::nullopt;
      }
    }
  };

  // 在选定路径上先递增再返回，与接收端从一开始的判断对应。
  seq_t do_prepare_submit(seq_t &out_seq) {
    return ++out_seq;
  }

  // 发送进度按路径存放，依赖各发送分片只写自己的计数槽。
  std::conditional_t<
    IS_ONE,
    seq_t, std::vector<seq_t>
  > out_seqs;

  // 接收状态由目标分片推进，独立路径无需共用一把跨核锁。
  std::conditional_t<
    IS_ONE,
    in_control_t, std::vector<in_control_t>
  > in_controls;
};

} // namespace crimson
