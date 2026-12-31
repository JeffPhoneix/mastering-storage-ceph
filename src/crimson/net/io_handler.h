// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <atomic>
#include <vector>

#include <seastar/core/lowres_clock.hh>
#include <seastar/core/timer.hh>
#include <seastar/util/later.hh>

#include "crimson/common/gated.h"
#include "crimson/common/smp_helpers.h"
#include "Fwd.h"
#include "SocketConnection.h"
#include "FrameAssemblerV2.h"

namespace crimson::net {

/**
 * io_handler_state
 *
 * It is required to populate the states from IOHandler to ProtocolV2
 * asynchronously.
 */
// 协议分片用这份快照判断恢复时是否还有输出，实际队列留在收发侧。
struct io_handler_state {
  // 最近接纳的入站消息序号，重连时可报告给对端。
  seq_num_t in_seq;
  // 表示有可调度输出，含到期确认和心跳。
  bool is_out_queued;
  // 表示仍保留已编码但未经对端确认的消息。
  bool has_out_sent;

  // 任一标志为真都表示恢复时还有发送工作需要考虑。
  bool is_out_queued_or_sent() const {
    return is_out_queued || has_out_sent;
  }

  /*
   * should be consistent with the accroding interfaces in IOHandler
   */

  // 会话重置总是清零接收进度，完整重置才同时丢弃发送状态。
  void reset_session(bool full) {
    in_seq = 0;
    if (full) {
      is_out_queued = false;
      has_out_sent = false;
    }
  }

  // 对端重新开始计数时，把待确认消息并入待发送状态。
  void reset_peer_state() {
    in_seq = 0;
    is_out_queued = is_out_queued_or_sent();
    has_out_sent = false;
  }

  // 快照没有逐条序号，无法从确认边界推算还剩多少条。
  void requeue_out_sent_up_to() {
    // noop since the information is insufficient
  }

  // 全部重排时只要原来有待确认消息，就必然产生待发送项。
  void requeue_out_sent() {
    if (has_out_sent) {
      has_out_sent = false;
      is_out_queued = true;
    }
  }
};

/**
 * HandshakeListener
 *
 * The interface class for IOHandler to notify the ProtocolV2.
 *
 * The notifications may be cross-core and must be sent to
 * SocketConnection::get_messenger_shard_id()
 */
// 由协议对象接收收发分片按序提交的三种通知。
class HandshakeListener {
public:
  // 这条通知流只有一个逻辑发送端和一个协议接收端。
  using proto_crosscore_ordering_t = smp_crosscore_ordering_t<crosscore_type_t::ONE>;
  // 跨分片调用序号独立于线上消息序号。
  using cc_seq_t = proto_crosscore_ordering_t::seq_t;

  // 通过监听接口析构时保留具体实现的清理行为。
  virtual ~HandshakeListener() = default;

  // 收发侧保存监听者地址，禁止复制或搬移被引用的对象。
  HandshakeListener(const HandshakeListener&) = delete;
  HandshakeListener(HandshakeListener &&) = delete;
  HandshakeListener &operator=(const HandshakeListener &) = delete;
  HandshakeListener &operator=(HandshakeListener &&) = delete;

  // 通知协议有输出需求，非服务端可能因此离开待机状态。
  virtual seastar::future<> notify_out(
      cc_seq_t cc_seq) = 0;

  // 将出错阶段、原异常和收发快照一起交给协议决定恢复方式。
  virtual seastar::future<> notify_out_fault(
      cc_seq_t cc_seq,
      const char *where,
      std::exception_ptr,
      io_handler_state) = 0;

  // 主动停用要求协议关闭，不走普通读写故障的重连判断。
  virtual seastar::future<> notify_mark_down(
      cc_seq_t cc_seq) = 0;

protected:
  // 仅供实现协议通知的派生类初始化。
  HandshakeListener() = default;
};

/**
 * IOHandler
 *
 * Implements the message read and write paths after the handshake, and also be
 * responsible to dispatch events. It is supposed to be working on the same
 * core with the underlying socket and the FrameAssemblerV2 class.
 */
// 在套接字分片驱动读写、重发与分发，协议命令通过独立序列到达。
class IOHandler final : public ConnectionHandler {
public:
  // 多个来源分片可并发提交，各自维护到当前收发分片的顺序。
  using io_crosscore_ordering_t = smp_crosscore_ordering_t<crosscore_type_t::N_ONE>;
  // 握手命令与反向通知分别维护自己的发送和接收进度。
  using proto_crosscore_ordering_t = smp_crosscore_ordering_t<crosscore_type_t::ONE>;
  // 处理器接口使用跨分片序号来识别尚未轮到的操作。
  using cc_seq_t = proto_crosscore_ordering_t::seq_t;

  // 创建时处于等待握手状态，并保存分发所需的连接引用。
  IOHandler(ChainedDispatchers &,
            SocketConnection &);

  // 析构前必须已完成旧分片清理并解除连接自引用。
  ~IOHandler() final;

  // 在途回调捕获处理器地址，因此实例本身不能随分片迁移而搬动。
  IOHandler(const IOHandler &) = delete;
  IOHandler(IOHandler &&) = delete;
  IOHandler &operator=(const IOHandler &) = delete;
  IOHandler &operator=(IOHandler &&) = delete;

/*
 * as ConnectionHandler
 */
public:
  // 任意分片都能读取原子发布的当前收发归属。
  seastar::shard_id get_shard_id() const final {
    return current_sid;
  }

  // 只允许所属分片查询连接标记，建立回调可能早于读写开放。
  bool is_connected() const final {
    ceph_assert_always(seastar::this_shard_id() == get_shard_id());
    return protocol_is_connected;
  }

  // 接受任意来源的消息，返回时可能只完成了本地排队。
  seastar::future<> send(MessageURef msg) final;

  // 将心跳请求排入与该来源消息共用的跨核顺序。
  seastar::future<> send_keepalive() final;

  // 返回收到上一次对端探测时记录的系统时间。
  clock_t::time_point get_last_keepalive() const final {
    ceph_assert_always(seastar::this_shard_id() == get_shard_id());
    return last_keepalive;
  }

  // 返回应答携带的探测时间，不能当作本地收包时刻。
  clock_t::time_point get_last_keepalive_ack() const final {
    ceph_assert_always(seastar::this_shard_id() == get_shard_id());
    return last_keepalive_ack;
  }

  // 在所属分片设置上层指定的心跳基准。
  void set_last_keepalive_ack(clock_t::time_point when) final {
    ceph_assert_always(seastar::this_shard_id() == get_shard_id());
    last_keepalive_ack = when;
  }

  // 主动切入丢弃状态，并抑制随后关闭时的本地重置回调。
  void mark_down() final;

/*
 * as IOHandler to be called by ProtocolV2 handshake
 *
 * The calls may be cross-core and asynchronous
 */
public:
  /*
   * should not be called cross-core
   */

  // 处理器配对时仅安装一次协议监听者。
  void set_handshake_listener(HandshakeListener &hl) {
    assert(seastar::this_shard_id() == get_shard_id());
    ceph_assert_always(handshake_listener == nullptr);
    handshake_listener = &hl;
  }

  // 复制接收进度和输出摘要，供故障移交与退出读写时使用。
  io_handler_state get_states() const {
    // might be called from prv_sid during wait_io_exit_dispatching()
    return {in_seq, is_out_queued(), has_out_sent()};
  }

  struct io_stat_printer {
    const IOHandler &io_handler;
  };
  void print_io_stat(std::ostream &out) const;

  // 首次被动接入时直接在套接字分片重建延迟状态。
  seastar::future<> set_accepted_sid(
      cc_seq_t cc_seq,
      seastar::shard_id sid,
      ConnectionFRef conn_fref);

  /*
   * may be called cross-core
   */

  // 连接已进入丢弃状态后按要求通知重置并等待后台任务退出。
  seastar::future<> close_io(
      cc_seq_t cc_seq,
      bool is_dispatch_reset,
      bool is_replace);

  /**
   * io_state_t
   *
   * The io_state is changed with the protocol state, to control the
   * io behavior accordingly.
   */
  // 当前分片的循环依据此状态决定能否使用帧装配器。
  enum class io_state_t : uint8_t {
    // 握手或恢复尚未完成，保留队列并等待状态变化。
    delay,   // IO is delayed until open.
    // 套接字可用，允许读写循环同时运行。
    open,    // Dispatch In and Out concurrently.
    // 连接已停用，新提交的普通消息直接丢弃。
    drop,    // Drop IO as the connection is closed.
    // 旧分片已交出收发权，只允许遗留循环退出。
    switched // IO is switched to a different core
             // (is moved to maybe_prv_shard_states)
  };
  friend class fmt::formatter<io_state_t>;

  // 按协议顺序切换状态，仅开放时接收装配器，延迟时可请求输出通知。
  seastar::future<> set_io_state(
      cc_seq_t cc_seq,
      io_state_t new_state,
      FrameAssemblerV2Ref fa,
      bool set_notify_out);

  // 读写让出套接字后，一并归还帧装配器和最终收发快照。
  struct exit_dispatching_ret {
    // 协议分片重新取得装配器所有权。
    FrameAssemblerV2Ref frame_assembler;
    // 记录循环退出时的进度，覆盖较早的故障快照。
    io_handler_state io_states;
  };
  // 等两条循环停止访问旧套接字后才能取回装配器。
  seastar::future<exit_dispatching_ret>
  wait_io_exit_dispatching(
      cc_seq_t cc_seq);

  // 部分重置保留发送侧，完整重置还会请求远端重置通知。
  seastar::future<> reset_session(
      cc_seq_t cc_seq,
      bool full);

  // 重置双方序号，将原有未确认消息保留到待发队列。
  seastar::future<> reset_peer_state(
      cc_seq_t cc_seq);

  // 按对端报告的接收边界剔除已收到的前缀，再排队剩余项。
  seastar::future<> requeue_out_sent_up_to(
      cc_seq_t cc_seq,
      seq_num_t msg_seq);

  // 不带对端进度时将所有未确认消息放回队首。
  seastar::future<> requeue_out_sent(
      cc_seq_t cc_seq);

  // 被动握手交付套接字归属，并通知是否替换同地址连接。
  seastar::future<> dispatch_accept(
      cc_seq_t cc_seq,
      seastar::shard_id new_sid,
      ConnectionFRef,
      bool is_replace);

  // 主动握手切换归属后在目标分片广播连接事件。
  seastar::future<> dispatch_connect(
      cc_seq_t cc_seq,
      seastar::shard_id new_sid,
      ConnectionFRef);

 private:
  class shard_states_t;
  // 每份分片上下文由单一指针持有，旧上下文可延后销毁。
  using shard_states_ref_t = std::unique_ptr<shard_states_t>;

  // 将门控、定时器和循环退出信号限制在各自的分片内。
  class shard_states_t {
  public:
    // 创建时绑定分片和任务门，迁移时另建一份。
    shard_states_t(seastar::shard_id _sid, io_state_t state)
      : sid{_sid}, io_state{state}, gate{_sid} {}

    // 查询这份上下文的固定归属，即使连接已切到别处。
    seastar::shard_id get_shard_id() const {
      return sid;
    }

    // 旧循环读取自己的状态，才能识别已发生迁移。
    io_state_t get_io_state() const {
      assert(seastar::this_shard_id() == sid);
      return io_state;
    }

    // 唤醒正在等待状态变化的写循环，并为离开开放态安排收尾。
    void set_io_state(io_state_t new_state) {
      assert(seastar::this_shard_id() == sid);
      // 同一状态不能重复发信号，外层负责过滤无变化的请求。
      assert(io_state != new_state);
      // 先兑现上一轮等待，再为下一次变化建立新的承诺。
      pr_io_state_changed.set_value();
      pr_io_state_changed = seastar::promise<>();
      // 只有离开开放态时才可能仍有写操作占用装配器。
      if (io_state == io_state_t::open) {
        // from open
        // 存在写循环才登记停止信号，空闲时不需要等待。
        if (out_dispatching) {
          ceph_assert_always(!out_exit_dispatching.has_value());
          out_exit_dispatching = seastar::promise<>();
        }
        // 离开开放态后禁止旧定时器再次调度发送。
        ack_timer.cancel();
      }
      // 同一分片内完成更新，等待者恢复后据此决定下一步。
      io_state = new_state;
    }

    // Armed only while open, so the timer is idle by the time these states
    // are replaced (to_new_sid()) or closed. A no-op if already armed: the
    // callback re-arms if the ack became owed later than it expected.
    // 在本分片安排延迟确认，已有计时任务时由原回调复查期限。
    template <typename Func>
    void arm_ack_timer(seastar::lowres_clock::time_point when, Func &&func) {
      assert(seastar::this_shard_id() == sid);
      assert(io_state == io_state_t::open);
      // 只在定时器空闲时装入回调和绝对触发时间。
      if (!ack_timer.armed()) {
        ack_timer.set_callback(std::forward<Func>(func));
        ack_timer.arm(when);
      }
    }

    // 延迟状态下唯一的写循环在此让出执行权。
    seastar::future<> wait_state_change() {
      assert(seastar::this_shard_id() == sid);
      return pr_io_state_changed.get_future();
    }

    // 将后台操作计入本分片的门，关闭时可统一等待。
    template <typename Func>
    void dispatch_in_background(
        const char *what, SocketConnection &who, Func &&func) {
      assert(seastar::this_shard_id() == sid);
      // 门关闭后不允许再产生依赖本上下文的后台工作。
      ceph_assert_always(!gate.is_closed());
      gate.dispatch_in_background(what, who, std::move(func));
    }

    // 每次开放只登记一个读循环，退出信号一直保留到最终回调。
    void enter_in_dispatching() {
      assert(seastar::this_shard_id() == sid);
      assert(io_state == io_state_t::open);
      ceph_assert_always(!in_exit_dispatching.has_value());
      in_exit_dispatching = seastar::promise<>();
    }

    // 读循环停止访问装配器后通知协议侧等待者。
    void exit_in_dispatching() {
      assert(seastar::this_shard_id() == sid);
      assert(io_state != io_state_t::open);
      ceph_assert_always(in_exit_dispatching.has_value());
      // 兑现后立即清除标志，使后到的等待者直接通过。
      in_exit_dispatching->set_value();
      in_exit_dispatching = std::nullopt;
    }

    // 在所属分片一次完成检查和占位，避免并发启动两个写循环。
    bool try_enter_out_dispatching(SocketConnection &conn) {
      assert(seastar::this_shard_id() == sid);
      // 已有循环会在下一轮重新检查队列。
      if (out_dispatching) {
        // already dispatching out
        return false;
      }
      switch (io_state) {
      // 开放态可直接写，延迟态可先启动唯一等待者。
      case io_state_t::open:
        [[fallthrough]];
      case io_state_t::delay:
        out_dispatching = true;
        return true;
      // 停用或迁走后禁止旧上下文再消费输出。
      case io_state_t::drop:
        [[fallthrough]];
      case io_state_t::switched:
        // do not dispatch out
        return false;
      default:
        // 未知状态无法判断写权限，必须终止。
        abort_wrong_io_state(conn);
      }
    }

    // defined out of line: logging io_state_t here, inside IOHandler, would
    // instantiate fmt::formatter<io_state_t> before it is declared (it can
    // only be declared after IOHandler). only this impossible-state path
    // formats it, so keep the hot switch inline and move the abort out.
    [[noreturn]] void abort_wrong_io_state(SocketConnection &conn);

    // 通知已停止使用旧装配器，写循环本身仍可等待重新开放。
    void notify_out_dispatching_stopped(
        const char *what, SocketConnection &conn);

    // 完全退出写循环时让出启动资格并兑现可能存在的退出信号。
    void exit_out_dispatching(
        const char *what, SocketConnection &conn) {
      assert(seastar::this_shard_id() == sid);
      ceph_assert_always(out_dispatching);
      out_dispatching = false;
      notify_out_dispatching_stopped(what, conn);
    }

    // 汇合读写两侧的停止信号，无在途操作的一侧即刻完成。
    seastar::future<> wait_io_exit_dispatching();

    // 取消门外的定时器，再等待门内所有任务结束。
    seastar::future<> close() {
      assert(seastar::this_shard_id() == sid);
      assert(!gate.is_closed());
      ack_timer.cancel();
      return gate.close();
    }

    // 核验已关闭的上下文没有遗留循环或未兑现的退出信号。
    bool assert_closed_and_exit() const {
      assert(seastar::this_shard_id() == sid);
      if (gate.is_closed()) {
        // 仅停用或已迁出的上下文应当完成关闭。
        ceph_assert_always(io_state == io_state_t::drop ||
                           io_state == io_state_t::switched);
        ceph_assert_always(!out_dispatching);
        ceph_assert_always(!out_exit_dispatching);
        ceph_assert_always(!in_exit_dispatching);
        return true;
      } else {
        // 门仍开放时不能把此上下文当作已清理。
        return false;
      }
    }

    // 为指定分片和初始状态单独分配上下文。
    static shard_states_ref_t create(
        seastar::shard_id sid, io_state_t state) {
      return std::make_unique<shard_states_t>(sid, state);
    }

    // 继承旧状态并标记旧分片已迁出，不搬移原门和定时器。
    static shard_states_ref_t create_from_previous(
        shard_states_t &prv_states, seastar::shard_id new_sid);

  private:
    // 此上下文的回调和退出信号所属分片。
    const seastar::shard_id sid;
    // 读写循环共享的本地执行状态。
    io_state_t io_state;

    // 跟踪后台收发和协议通知，关闭时等待它们完成。
    crimson::common::Gated gate;
    // 唤醒因延迟而挂起的写循环，每次状态变化后重建。
    seastar::promise<> pr_io_state_changed;
    // 从成功取得写资格到彻底退出期间保持为真，包含延迟等待期。
    bool out_dispatching = false;
    // 离开开放态时若写循环仍在运行，用它等待停止访问套接字。
    std::optional<seastar::promise<>> out_exit_dispatching;
    // 读循环进入时创建，由最终清理回调兑现。
    std::optional<seastar::promise<>> in_exit_dispatching;
    // 低分辨率定时器限制未被其他消息捎带的确认等待时间。
    seastar::timer<seastar::lowres_clock> ack_timer;
  };

  // 同时服务有序协议命令和本地故障，后者无须传入跨核序号。
  void do_set_io_state(
      io_state_t new_state,
      std::optional<cc_seq_t> cc_seq = std::nullopt,
      FrameAssemblerV2Ref fa = nullptr,
      bool set_notify_out = false);

  // 查询当前上下文，旧循环应改用自己捕获的上下文。
  io_state_t get_io_state() const {
    return shard_states->get_io_state();
  }

  // 回退发送序号并把未确认项按原顺序放回队首。
  void do_requeue_out_sent();

  // 先按对端进度过滤，再重排还需要发送的后缀。
  void do_requeue_out_sent_up_to(seq_num_t seq);

  // 接收协议移交的装配器并校验套接字位于本分片。
  void assign_frame_assembler(FrameAssemblerV2Ref);

  // 到达或被唤醒时重新定位收发分片，沿用原提交序号。
  seastar::future<> send_recheck_shard(cc_seq_t, core_id_t, MessageFRef);

  // 只有轮到本来源的序号时才能操作发送队列。
  seastar::future<> do_send(cc_seq_t, core_id_t, MessageFRef);

  // 心跳跨核到达后同样需要检查连接是否已迁走。
  seastar::future<> send_keepalive_recheck_shard(cc_seq_t, core_id_t);

  // 按来源顺序合并尚未发送的心跳请求。
  seastar::future<> do_send_keepalive(cc_seq_t, core_id_t);

  // 两阶段交接中，可选替换标志有值表示接入，无值表示主动连接。
  seastar::future<> to_new_sid(
      cc_seq_t cc_seq,
      seastar::shard_id new_sid,
      ConnectionFRef,
      std::optional<bool> is_replace);

  // 本地重置事件至多投递一次，主动停用会抑制它。
  void dispatch_reset(bool is_replace);

  // 完整重置会话时通知对端状态丢失。
  void dispatch_remote_reset();

  // 只有可立即安排的输出才启动写循环，尚未到期的确认可继续等待。
  bool is_out_queued() const {
    return (!out_pending_msgs.empty() ||
            ack_due ||
            need_keepalive ||
            next_keepalive_ack.has_value());
  }

  // 待确认队列非空说明仍有可能需要重发的消息。
  bool has_out_sent() const {
    return !out_sent_msgs.empty();
  }

  // 清除接收序号和对应的累计确认。
  void reset_in();

  // 清空发送队列和挂起的控制帧需求。
  void reset_out();

  // 仅清除已发副本并重置发送序号，保留尚未发送的消息。
  void discard_out_sent();

  // 写循环绑定启动时的上下文，迁移后据此结束旧循环。
  seastar::future<> do_out_dispatch(shard_states_t &ctx);

#ifdef UNIT_TESTS_BUILT
  struct sweep_ret {
    ceph::bufferlist bl;
    std::vector<ceph::msgr::v2::Tag> tags;
  };
  sweep_ret
#else
  ceph::bufferlist
#endif
  /**
   * Encode and drain pending outgoing messages into a single bufferlist
   * for a batched socket write. Stops early when the accumulated number
   * of buffer fragments reaches crimson_osd_max_send_buffers to prevent
   * overflowing seastar's uint16_t packet fragment
   * counter. Un-swept messages remain in the queue and are picked up
   * by the next do_out_dispatch() iteration.
   */
  sweep_out_pending_msgs_to_sent(
      bool require_keepalive,
      std::optional<utime_t> maybe_keepalive_ack,
      bool require_ack);

  // 恢复或迁移后按现存输出需求决定是否唤醒写循环。
  void maybe_notify_out_dispatch();

  // 需要时通知协议退出待机，并尝试取得本地写资格。
  void notify_out_dispatch();

  // 按累计确认值释放可靠连接上已确认的队首消息。
  void ack_out_sent(seq_num_t seq);

  // a message was read: defer its ack, or make an ack frame due
  // 按消息数和逻辑字节数累计本批待确认量。
  void note_ack_owed(std::size_t msg_size);

  // 到期后复查当前欠账，防止旧计时任务提前确认新一批消息。
  void on_ack_timer();

  // 将确认变成需要立即调度的输出。
  void set_ack_due();

  // the ack was written, or is no longer needed
  // 消息已纳入输出批次或会话重置后清零确认计数。
  void clear_ack_owed();

  // 在获得接收额度后读取载荷、核验序号并交给上层。
  seastar::future<> read_message(
      shard_states_t &ctx,
      utime_t throttle_stamp,
      std::size_t msg_size);

  // 每轮先读帧前导，再按标签选择消息或控制帧处理路径。
  void do_in_dispatch();

  // 回到旧分片关闭任务门，等待遗留回调后释放上下文。
  seastar::future<> cleanup_prv_shard(seastar::shard_id prv_sid);

private:
  // 指向当前收发分片使用的上下文，旧循环另持原上下文引用。
  shard_states_ref_t shard_states;

  // the shard of shard_states, which can be read from any core
  // 原子编号最后发布，跨核发送者到达后仍需复核。
  std::atomic<seastar::shard_id> current_sid;

  // 与固定协议分片交换有序命令和通知。
  proto_crosscore_ordering_t proto_crosscore;

  // 按来源分片跟踪消息和心跳的提交进度。
  io_crosscore_ordering_t io_crosscore;

  // drop was happening in the previous sid
  // 记录交接之前已停用的分片，关闭时仍需回去清理。
  std::optional<seastar::shard_id> maybe_dropped_sid;

  // the remaining states in the previous sid for cleanup, see to_new_sid()
  // 暂存迁出前的上下文，直到旧门内的任务全部完成。
  shard_states_ref_t maybe_prv_shard_states;

  // 借用信使提供的分发链，在收发分片调用上层。
  ChainedDispatchers &dispatchers;

  // 反向访问所属连接的身份、策略和信使分片。
  SocketConnection &conn;

  // core local reference for dispatching, valid until reset/close
  // 当前分片供回调共享的连接引用，迁移时重建，关闭时解除。
  ConnectionRef conn_ref;

  // 非拥有指针，构造配对后指向协议状态机。
  HandshakeListener *handshake_listener = nullptr;

  // 开放时由收发侧独占，读写退出后归还协议分片。
  FrameAssemblerV2Ref frame_assembler;

  // 建连事件前置位，离开开放态时清除。
  bool protocol_is_connected = false;

  // 初始允许通知一次本地重置，主动停用或已通知后清除。
  bool need_dispatch_reset = true;

  /*
   * out states for writing
   */

  /// the seq num of the last transmitted message
  // 最近分配给消息的线上序号，重排未确认后缀时回退。
  seq_num_t out_seq = 0;

  // messages to be resent after connection gets reset
  // 同时容纳新消息和重新排到队首的旧消息。
  std::deque<MessageFRef> out_pending_msgs;

  // messages sent, but not yet acked by peer
  // 可靠模式在组批时即保存副本，写入成功仍要等待对端确认。
  std::deque<MessageFRef> out_sent_msgs;

  // 合并多个待发送的心跳请求，一个批次最多取走一次。
  bool need_keepalive = false;

  // 保存下一次要回显的对端心跳时间戳，空值表示无需回复。
  std::optional<utime_t> next_keepalive_ack = std::nullopt;

  // Every outgoing message carries the ack in its header (ack_seq), so the
  // messages read since the last write are acked by whatever is written
  // next. A standalone ack frame becomes due only if nothing is written for
  // ack_delay, or the unacked messages or bytes reach their limits.
  // 自上次清零以来尚待确认的消息条数。
  uint64_t ack_left = 0;
  // 累计不含消息头的逻辑字节数。
  uint64_t ack_left_bytes = 0;
  // 为真时即使没有业务消息也需要调度确认输出。
  bool ack_due = false;
  // when ack_left last became non-zero
  // 从本批首条消息开始计时，后续消息不推迟期限。
  seastar::lowres_clock::time_point ack_owed_since;
  // crimson_msgr_ack_*, read when the connection is created
  // 建连时读取的毫秒延迟，零表示立即调度。
  const std::chrono::milliseconds ack_delay;
  // 待确认消息条数达到此上限即调度输出，配置最小值为一。
  const uint64_t ack_max_pending_msgs;
  // 达到此逻辑字节数即触发确认，与条数条件取或。
  const uint64_t ack_max_pending_bytes;

  // 延迟状态下协议可要求有新输出时通知它恢复连接。
  bool need_notify_out = false;

  /*
   * in states for reading
   */

  /// the seq num of the last received message
  // 最近接纳的入站序号，也是后续发出帧的累计确认值。
  seq_num_t in_seq = 0;

  // 本地收到心跳请求时记录的系统时间。
  clock_t::time_point last_keepalive;

  // 对端应答回显的探测时间，也可由上层设定。
  clock_t::time_point last_keepalive_ack;
};

inline std::ostream& operator<<(
    std::ostream& out, IOHandler::io_stat_printer stat) {
  stat.io_handler.print_io_stat(out);
  return out;
}

} // namespace crimson::net

template <>
struct fmt::formatter<crimson::net::io_handler_state> {
  constexpr auto parse(format_parse_context& ctx) {
    return ctx.begin();
  }

  template <typename FormatContext>
  auto format(crimson::net::io_handler_state state, FormatContext& ctx) const {
    return fmt::format_to(
        ctx.out(),
        "io(in_seq={}, is_out_queued={}, has_out_sent={})",
        state.in_seq,
        state.is_out_queued,
        state.has_out_sent);
  }
};

template <>
struct fmt::formatter<crimson::net::IOHandler::io_state_t>
  : fmt::formatter<std::string_view> {
  template <typename FormatContext>
  auto format(crimson::net::IOHandler::io_state_t state, FormatContext& ctx) const {
    using enum crimson::net::IOHandler::io_state_t;
    std::string_view name;
    switch (state) {
    case delay:
      name = "delay";
      break;
    case open:
      name = "open";
      break;
    case drop:
      name = "drop";
      break;
    case switched:
      name = "switched";
      break;
    default:
      name = "undefined";
    }
    return formatter<string_view>::format(name, ctx);
  }
};

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::net::IOHandler::io_stat_printer> : fmt::ostream_formatter {};
#endif
