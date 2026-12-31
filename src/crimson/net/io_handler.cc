// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "io_handler.h"

#include "auth/Auth.h"

#include "common/ceph_time_fmt.h"
#include "crimson/common/formatter.h"
#include "crimson/common/log.h"
#include "crimson/net/Errors.h"
#include "crimson/net/chained_dispatchers.h"
#include "crimson/net/SocketMessenger.h"
#include "msg/Message.h"
#include "msg/msg_fmt.h"
#include "include/utime_fmt.h"

using namespace ceph::msgr::v2;
using crimson::common::local_conf;

namespace {

seastar::logger& logger() {
  return crimson::get_logger(ceph_subsys_ms);
}

// 解码失败或遇到非法帧标签时抛出协议错误，让接收循环统一收尾。
[[noreturn]] void abort_in_fault() {
  throw std::system_error(make_error_code(crimson::net::error::negotiation_failure));
}

// 异步读取期间连接已离开开放态时中止本轮协议处理。
[[noreturn]] void abort_protocol() {
  throw std::system_error(make_error_code(crimson::net::error::protocol_aborted));
}

// 以消息各载荷段的逻辑长度计量限流额度和确认字节数。
std::size_t get_msg_size(const FrameAssembler &rx_frame_asm)
{
  // 至少应存在消息头段，否则索引零没有对应内容。
  ceph_assert(rx_frame_asm.get_num_segments() > 0);
  size_t sum = 0;
  // we don't include SegmentIndex::Msg::HEADER.
  // 从第二段开始逐段累加字节数，不把帧头或传输填充算入载荷。
  for (size_t idx = 1; idx < rx_frame_asm.get_num_segments(); idx++) {
    sum += rx_frame_asm.get_segment_logical_len(idx);
  }
  return sum;
}

} // namespace anonymous

namespace crimson::net {

// 初始化等待握手的收发上下文，先归属于创建连接的信使分片。
IOHandler::IOHandler(ChainedDispatchers &dispatchers,
                     SocketConnection &conn)
  // 延迟状态允许消息提前排队，套接字开放前不会写出。
  : shard_states(shard_states_t::create(
        seastar::this_shard_id(), io_state_t::delay)),
    current_sid(seastar::this_shard_id()),
    dispatchers(dispatchers),
    conn(conn),
    // 保留可供本地分发共享的连接引用，关闭时必须显式解除。
    conn_ref(conn.get_local_shared_foreign_from_this()),
    // 建连时固定延迟毫秒数、待确认条数和字节上限。
    ack_delay(local_conf().get_val<std::chrono::milliseconds>(
        "crimson_msgr_ack_delay")),
    ack_max_pending_msgs(local_conf().get_val<uint64_t>(
        "crimson_msgr_ack_max_pending_msgs")),
    ack_max_pending_bytes(local_conf().get_val<Option::size_t>(
        "crimson_msgr_ack_max_pending_bytes"))
{}

// 销毁时检查旧上下文与分发用的连接引用均已解除。
IOHandler::~IOHandler()
{
  // close_io() must be finished
  ceph_assert_always(maybe_prv_shard_states == nullptr);
  // should be true in the according shard
  // ceph_assert_always(shard_states->assert_closed_and_exit());
  assert(!conn_ref);
}

// 将控制帧和待发消息组成一次写入，可靠模式保留可重发的消息。
#ifdef UNIT_TESTS_BUILT
IOHandler::sweep_ret
#else
ceph::bufferlist
#endif
IOHandler::sweep_out_pending_msgs_to_sent(
  bool require_keepalive,
  std::optional<utime_t> maybe_keepalive_ack,
  bool require_ack)
{
  // 只处理本轮开始时排队的消息，另行记录实际编码的条数。
  std::size_t num_msgs = out_pending_msgs.size();
  // 限制依据是缓冲片段数，一个消息可能贡献多个片段。
  const unsigned max_bufs =
      local_conf().get_val<uint64_t>("crimson_osd_max_send_buffers"_ckey);
  ceph::bufferlist bl;

#ifdef UNIT_TESTS_BUILT
  std::vector<Tag> tags;
#endif

  // 本轮需要主动探测时先编码心跳请求。
  if (unlikely(require_keepalive)) {
    auto keepalive_frame = KeepAliveFrame::Encode();
    // 经当前装配器生成可写入套接字的帧字节。
    bl.append(frame_assembler->get_buffer(keepalive_frame));
#ifdef UNIT_TESTS_BUILT
    auto tag = KeepAliveFrame::tag;
    tags.push_back(tag);
#endif
  }

  // 存在待回复时间戳时原样回显，可与主动心跳同批发送。
  if (unlikely(maybe_keepalive_ack.has_value())) {
    auto keepalive_ack_frame = KeepAliveFrameAck::Encode(*maybe_keepalive_ack);
    bl.append(frame_assembler->get_buffer(keepalive_ack_frame));
#ifdef UNIT_TESTS_BUILT
    auto tag = KeepAliveFrameAck::tag;
    tags.push_back(tag);
#endif
  }

  // 只有无业务消息可捎带时才需要独立的累计确认帧。
  if (require_ack && num_msgs == 0u) {
    // 确认到最近接纳的消息序号，控制帧本身不消耗消息序号。
    auto ack_frame = AckFrame::Encode(in_seq);
    bl.append(frame_assembler->get_buffer(ack_frame));
#ifdef UNIT_TESTS_BUILT
    auto tag = AckFrame::tag;
    tags.push_back(tag);
#endif
  }

  std::size_t num_swept = 0;
  // 按队首顺序编码，循环结束后统一移除实际处理的前缀。
  for (std::size_t i = 0; i < num_msgs; ++i) {
    auto& msg = out_pending_msgs[i];

    // 使用信使本端身份标记消息来源。
    msg->get_header().src = conn.messenger.get_myname();

    // 根据这次握手的特性重新编码，重排消息也经过此处。
    msg->encode(conn.features, 0);

    // 新消息和重排消息都必须尚未带有有效发送序号。
    ceph_assert(!msg->get_seq() && "message already has seq");
    // 在实际组批时连续分配序号，未进入本批的消息暂不编号。
    msg->set_seq(++out_seq);

    ceph_msg_header &header = msg->get_header();
    ceph_msg_footer &footer = msg->get_footer();

    // 将通用消息头尾转换为二版头部，其中包含反向流量的累计确认。
    ceph_msg_header2 header2{header.seq,        header.tid,
                             header.type,       header.priority,
                             header.version,
                             ceph_le32(0),      header.data_off,
                             // 携带当前接收进度，让对端释放此前保留的消息。
                             ceph_le64(in_seq),
                             footer.flags,      header.compat_version,
                             header.reserved};

    // 保留前段、中段和数据段边界，交由帧装配器封装。
    auto message = MessageFrame::Encode(header2,
        msg->get_payload(), msg->get_middle(), msg->get_data());
    logger().debug("{} --> #{} === {} ({})",
		   conn, msg->get_seq(), *msg, msg->get_type());
    // 追加完整消息帧后才统计已处理条数。
    bl.append(frame_assembler->get_buffer(message));
#ifdef UNIT_TESTS_BUILT
    auto tag = MessageFrame::tag;
    tags.push_back(tag);
#endif
    ++num_swept;
    // 每条消息完成后检查片段数，最后一条可能让本批越过阈值。
    if (bl.get_num_buffers() >= max_bufs) {
      break;
    }
  }

  // 可靠模式在异步写入前就要保留副本，写失败后才能重排。
  if (!conn.policy.lossy) {
    // 仅转移已编码的前缀，保持与原待确认队列相同的发送顺序。
    out_sent_msgs.insert(
        out_sent_msgs.end(),
        std::make_move_iterator(out_pending_msgs.begin()),
        std::make_move_iterator(out_pending_msgs.begin() + num_swept));
  }
  // 两种策略都移除本批消息，余下部分留到下一轮。
  out_pending_msgs.erase(
      out_pending_msgs.begin(),
      out_pending_msgs.begin() + num_swept);

#ifdef UNIT_TESTS_BUILT
  return sweep_ret{std::move(bl), tags};
#else
  return bl;
#endif
}

// 允许任意分片提交消息，由目标分片串行更新实际队列。
seastar::future<> IOHandler::send(MessageURef _msg)
{
  // may be invoked from any core
  // 跨核持有原消息，让其引用可回到来源分片释放。
  MessageFRef msg = seastar::make_foreign(std::move(_msg));
  // 取本来源分片的提交序号，与其他来源的进度相互独立。
  auto cc_seq = io_crosscore.prepare_submit();
  auto source_core = seastar::this_shard_id();
  logger().debug("{} send {} send() to core {} -- {}",
                 conn, cc_seq, get_shard_id(), *msg);
  // sid may be changed on-the-fly during the submission
  // 已在当前收发分片时可同步检查顺序并入队。
  if (source_core == get_shard_id()) {
    return do_send(cc_seq, source_core, std::move(msg));
  } else {
    // 远程提交携带原始来源和序号，便于目标在迁移后仍按原顺序接收。
    return seastar::smp::submit_to(
        get_shard_id(),
        [this, cc_seq, source_core, msg=std::move(msg)]() mutable {
      // 到达目标后再次核实归属，避免在旧分片改队列。
      return send_recheck_shard(cc_seq, source_core, std::move(msg));
    });
  }
}

// 每次跨核到达或顺序等待结束后都重新检查当前归属。
seastar::future<> IOHandler::send_recheck_shard(
  cc_seq_t cc_seq,
  core_id_t source_core,
  MessageFRef msg)
{
  // sid may be changed on-the-fly during the submission
  // 只有仍在目标分片才可操作本地排序状态。
  if (seastar::this_shard_id() == get_shard_id()) {
    return do_send(cc_seq, source_core, std::move(msg));
  } else {
    logger().debug("{} send {} send_recheck_shard() "
                   "redirected from core {} to {} -- {}",
                   conn, cc_seq, source_core, get_shard_id(), *msg);
    // 已迁走就连同原消息继续转发，不重新取号。
    return seastar::smp::submit_to(
        get_shard_id(),
        [this, cc_seq, source_core, msg=std::move(msg)]() mutable {
      return send_recheck_shard(cc_seq, source_core, std::move(msg));
    });
  }
}

// 在当前收发分片按来源提交次序接纳消息。
seastar::future<> IOHandler::do_send(
  cc_seq_t cc_seq,
  core_id_t source_core,
  MessageFRef msg)
{
  assert(seastar::this_shard_id() == get_shard_id());
  // 只有紧邻上次进度的序号才能前进，并唤醒同来源等待者。
  if (io_crosscore.proceed_or_wait(cc_seq, source_core)) {
    logger().debug("{} got {} do_send() from core {} -- {}",
                   conn, cc_seq, source_core, *msg);
    // 停用后仍消耗提交序号，但不再把消息放进待发队列。
    if (get_io_state() != io_state_t::drop) {
      // 先移交消息，再通知写循环，延迟状态下可以等待重新开放。
      out_pending_msgs.push_back(std::move(msg));
      notify_out_dispatch();
    }
    // 此处完成仅表示本次提交已处置，甚至可能因停用而被丢弃。
    return seastar::now();
  } else {
    logger().debug("{} got {} do_send() from core {}, wait at {} -- {}",
                   conn, cc_seq, source_core,
                   io_crosscore.get_in_seq(source_core),
                   *msg);
    // 暂存消息等待前序操作或迁移唤醒，恢复时重新查找目标。
    return io_crosscore.wait(cc_seq, source_core
    ).then([this, cc_seq, source_core, msg=std::move(msg)]() mutable {
      return send_recheck_shard(cc_seq, source_core, std::move(msg));
    });
  }
}

// 心跳和普通消息共用每个来源的提交顺序。
seastar::future<> IOHandler::send_keepalive()
{
  // may be invoked from any core
  // 在来源分片分配一次序号，后续重定向保留该值。
  auto cc_seq = io_crosscore.prepare_submit();
  auto source_core = seastar::this_shard_id();
  logger().debug("{} send {} send_keepalive() to core {}",
                 conn, cc_seq, get_shard_id());
  // sid may be changed on-the-fly during the submission
  // 本地直接进入排序检查，远程则可能在投递期间遇到迁移。
  if (source_core == get_shard_id()) {
    return do_send_keepalive(cc_seq, source_core);
  } else {
    // 将原始来源一起提交，避免按中转分片错误排序。
    return seastar::smp::submit_to(
        get_shard_id(),
        [this, cc_seq, source_core] {
      return send_keepalive_recheck_shard(cc_seq, source_core);
    });
  }
}

// 心跳请求到达后重新定位当前持有发送标志的分片。
seastar::future<> IOHandler::send_keepalive_recheck_shard(
  cc_seq_t cc_seq,
  core_id_t source_core)
{
  // sid may be changed on-the-fly during the submission
  // 归属仍匹配才能更新本连接的待发心跳。
  if (seastar::this_shard_id() == get_shard_id()) {
    return do_send_keepalive(cc_seq, source_core);
  } else {
    logger().debug("{} send {} send_keepalive_recheck_shard() "
                   "redirected from core {} to {}",
                   conn, cc_seq, source_core, get_shard_id());
    // 继续转发到最新目标，保留原提交顺序。
    return seastar::smp::submit_to(
        get_shard_id(),
        [this, cc_seq, source_core] {
      return send_keepalive_recheck_shard(cc_seq, source_core);
    });
  }
}

// 轮到本次心跳后，把多次探测合并为一个待发标志。
seastar::future<> IOHandler::do_send_keepalive(
  cc_seq_t cc_seq,
  core_id_t source_core)
{
  assert(seastar::this_shard_id() == get_shard_id());
  // 不能越过同来源尚未到达的消息或心跳。
  if (io_crosscore.proceed_or_wait(cc_seq, source_core)) {
    logger().debug("{} got {} do_send_keeplive() from core {}: need_keepalive={}",
                   conn, cc_seq, source_core, need_keepalive);
    // 已经安排的探测可覆盖本次请求，无需再次启动写循环。
    if (!need_keepalive) {
      need_keepalive = true;
      // 即使置位，停用状态也不会取得写资格。
      notify_out_dispatch();
    }
    return seastar::now();
  } else {
    logger().debug("{} got {} do_send_keepalive() from core {}, wait at {}",
                   conn, cc_seq, source_core,
                   io_crosscore.get_in_seq(source_core));
    // 等待顺序进展后复核归属，避免迁移时访问旧分片状态。
    return io_crosscore.wait(cc_seq, source_core
    ).then([this, cc_seq, source_core] {
      return send_keepalive_recheck_shard(cc_seq, source_core);
    });
  }
}

// 用户主动停用时先在收发分片阻止新输出，再通知协议层。
void IOHandler::mark_down()
{
  ceph_assert_always(seastar::this_shard_id() == get_shard_id());
  // 先取消本地重置通知，即使另一条关闭路径已先到达也有效。
  need_dispatch_reset = false;
  // 已停用则无需重复发起协议关闭。
  if (get_io_state() == io_state_t::drop) {
    return;
  }

  // 为反向通知取得序号，使其与其他收发事件按序到达协议侧。
  auto cc_seq = proto_crosscore.prepare_submit();
  logger().info("{} mark_down() at {}, send {} notify_mark_down()",
                conn, io_stat_printer{*this}, cc_seq);
  // 先进入丢弃状态，防止异步通知返回前继续接纳新消息。
  do_set_io_state(io_state_t::drop);
  // 后台通知计入当前分片的门，调用方无需同步等待关闭完成。
  shard_states->dispatch_in_background(
      "notify_mark_down", conn, [this, cc_seq] {
    // 回到固定的信使分片操作协议状态机。
    return seastar::smp::submit_to(
        conn.get_messenger_shard_id(), [this, cc_seq] {
      // 由监听者接手后续注销和资源清理。
      return handshake_listener->notify_mark_down(cc_seq);
    });
  });
}

void IOHandler::print_io_stat(std::ostream &out) const
{
  assert(seastar::this_shard_id() == get_shard_id());
  out << "io_stat("
      << "io_state=" << fmt::format("{}", get_io_state())
      << ", in_seq=" << in_seq
      << ", out_seq=" << out_seq
      << ", out_pending_msgs_size=" << out_pending_msgs.size()
      << ", out_sent_msgs_size=" << out_sent_msgs.size()
      << ", ack_left=" << ack_left
      << ", ack_due=" << ack_due
      << ", need_keepalive=" << need_keepalive
      << ", need_keepalive_ack=" << bool(next_keepalive_ack)
      << ")";
}

// 校验协议交来的装配器和底层套接字均可在当前分片使用。
void IOHandler::assign_frame_assembler(FrameAssemblerV2Ref fa)
{
  assert(fa != nullptr);
  // 旧装配器必须已归还，禁止用新对象覆盖在途读写资源。
  ceph_assert_always(frame_assembler == nullptr);
  frame_assembler = std::move(fa);
  // 分别核实装配器的执行分片和套接字的实际归属。
  ceph_assert_always(
      frame_assembler->get_shard_id() == get_shard_id());
  // should have been set through dispatch_accept/connect()
  ceph_assert_always(
      frame_assembler->get_socket_shard_id() == get_shard_id());
  // 开放读写前套接字必须仍然有效。
  ceph_assert_always(frame_assembler->is_socket_valid());
}

// 在收发分片协调状态变化、套接字移交和读循环启动。
void IOHandler::do_set_io_state(
    io_state_t new_state,
    std::optional<cc_seq_t> cc_seq,
    FrameAssemblerV2Ref fa,
    bool set_notify_out)
{
  ceph_assert_always(seastar::this_shard_id() == get_shard_id());
  auto prv_state = get_io_state();
  logger().debug("{} got {} do_set_io_state(): prv_state={}, new_state={}, "
                 "fa={}, set_notify_out={}, at {}",
                 conn,
                 cc_seq.has_value() ? fmt::format("{} ", *cc_seq) : "",
                 prv_state, new_state,
                 fa ? "present" : "N/A", set_notify_out,
                 io_stat_printer{*this});
  // 重复开放会让两条读循环同时访问同一个套接字。
  ceph_assert_always(!(
    new_state == io_state_t::open && prv_state == io_state_t::open
  ));

  // 主动停用可能抢在协议开放命令之前到达，丢弃态不可逆转。
  if (prv_state == io_state_t::drop) {
    // only possible due to a racing mark_down() from user
    // 迟到的开放命令仍携带装配器，接管后立即停用套接字。
    if (new_state == io_state_t::open) {
      assign_frame_assembler(std::move(fa));
      frame_assembler->shutdown_socket<false>(nullptr);
    } else {
      assert(fa == nullptr);
    }
    // 保持丢弃状态，不启动新循环或覆盖通知标志。
    return;
  }

  bool dispatch_in = false;
  // 开放前必须已经完成建连事件所需的连接标记更新。
  if (new_state == io_state_t::open) {
    // to open
    ceph_assert_always(protocol_is_connected == true);
    // 先接管装配器，等所有状态更新后再启动接收。
    assign_frame_assembler(std::move(fa));
    dispatch_in = true;
  // 离开开放态时收回已连接标记，并打断旧套接字上的读写。
  } else if (prv_state == io_state_t::open) {
    // from open
    ceph_assert_always(protocol_is_connected == true);
    protocol_is_connected = false;
    assert(fa == nullptr);
    ceph_assert_always(frame_assembler->is_socket_valid());
    // 停用只触发在途操作退出，装配器还需等待两侧让出。
    frame_assembler->shutdown_socket<false>(nullptr);
  } else {
    // 其余状态转换不应携带新的装配器。
    assert(fa == nullptr);
  }

  // 只有延迟状态允许协议要求在出现输出时通知它。
  if (new_state == io_state_t::delay) {
    need_notify_out = set_notify_out;
    // 安装通知需求后立即检查已有队列，避免错过先到的消息。
    if (need_notify_out) {
      maybe_notify_out_dispatch();
    }
  } else {
    assert(set_notify_out == false);
    // 离开延迟状态后不再请求协议因输出而恢复。
    need_notify_out = false;
  }

  // FIXME: simplify and drop the prv_state == new_state case
  // 仅真实变化才唤醒状态等待者并重建等待信号。
  if (prv_state != new_state) {
    shard_states->set_io_state(new_state);
  }

  // 恢复开放时若仍欠确认，立即调度以覆盖未交换接收进度的替换路径。
  if (new_state == io_state_t::open && ack_left > 0) {
    // Still owed from before the fault, possibly from another reactor.
    // A reconnect has already told the peer our in_seq, but a replacing
    // session may not have, so ack now rather than after ack_delay.
    set_ack_due();
  }

  /*
   * not atomic below
   */

  // 所有同步状态就绪后才能启动可能回调上层的接收循环。
  if (dispatch_in) {
    do_in_dispatch();
  }
}

// 按协议命令顺序应用状态变更，等待期间保留装配器所有权。
seastar::future<> IOHandler::set_io_state(
    cc_seq_t cc_seq,
    io_state_t new_state,
    FrameAssemblerV2Ref fa,
    bool set_notify_out)
{
  assert(seastar::this_shard_id() == get_shard_id());
  // 跨核到达顺序可能不同于提交顺序，前序未到时不能应用。
  if (!proto_crosscore.proceed_or_wait(cc_seq)) {
    logger().debug("{} got {} set_io_state(), wait at {}",
                   conn, cc_seq, proto_crosscore.get_in_seq());
    // 把装配器移入延续，唤醒后携原序号再次检查。
    return proto_crosscore.wait(cc_seq
    ).then([this, cc_seq, new_state,
            fa=std::move(fa), set_notify_out]() mutable {
      return set_io_state(cc_seq, new_state, std::move(fa), set_notify_out);
    });
  }

  // 应用完成即回报协议侧，后台读写不属于此返回结果。
  do_set_io_state(new_state, cc_seq, std::move(fa), set_notify_out);
  return seastar::now();
}

// 等在途收发停止使用旧套接字，再把装配器和快照归还协议侧。
seastar::future<IOHandler::exit_dispatching_ret>
IOHandler::wait_io_exit_dispatching(
    cc_seq_t cc_seq)
{
  assert(seastar::this_shard_id() == get_shard_id());
  // 必须排在使套接字失效的状态命令之后。
  if (!proto_crosscore.proceed_or_wait(cc_seq)) {
    logger().debug("{} got {} wait_io_exit_dispatching(), wait at {}",
                   conn, cc_seq, proto_crosscore.get_in_seq());
    // 等待进度变化，重新进入时再核验此命令是否轮到。
    return proto_crosscore.wait(cc_seq
    ).then([this, cc_seq] {
      return wait_io_exit_dispatching(cc_seq);
    });
  }

  logger().debug("{} got {} wait_io_exit_dispatching()",
                 conn, cc_seq);
  // 已离开开放态且套接字已停用，仍可能有尚未返回的读写回调。
  ceph_assert_always(get_io_state() != io_state_t::open);
  ceph_assert_always(frame_assembler != nullptr);
  ceph_assert_always(!frame_assembler->is_socket_valid());
  return seastar::futurize_invoke([this] {
    // cannot be running in parallel with to_new_sid()
    // 若迁移前已经停用，新上下文已关闭，遗留循环在旧分片。
    if (maybe_dropped_sid.has_value()) {
      ceph_assert_always(get_io_state() == io_state_t::drop);
      assert(shard_states->assert_closed_and_exit());
      auto prv_sid = *maybe_dropped_sid;
      // 回到旧分片取得属于它的读写退出信号。
      return seastar::smp::submit_to(prv_sid, [this] {
        logger().debug("{} got wait_io_exit_dispatching from prv_sid", conn);
        assert(maybe_prv_shard_states != nullptr);
        return maybe_prv_shard_states->wait_io_exit_dispatching();
      });
    } else {
      // 正常情况下直接等当前上下文的两个方向让出装配器。
      return shard_states->wait_io_exit_dispatching();
    }
  }).then([this] {
    logger().debug("{} finish wait_io_exit_dispatching at {}",
                   conn, io_stat_printer{*this});
    ceph_assert_always(frame_assembler != nullptr);
    ceph_assert_always(!frame_assembler->is_socket_valid());
    // 两侧均已停止访问后才把装配器的执行归属改回信使分片。
    frame_assembler->set_shard_id(conn.get_messenger_shard_id());
    // 连同退出时的接收序号和发送摘要一起交还，供协议判断恢复。
    return exit_dispatching_ret{
      std::move(frame_assembler),
      get_states()};
  });
}

// 在读写暂停时按握手要求执行部分或完整会话重置。
seastar::future<> IOHandler::reset_session(
    cc_seq_t cc_seq,
    bool full)
{
  assert(seastar::this_shard_id() == get_shard_id());
  // 重置不能越过更早的停用或队列操作。
  if (!proto_crosscore.proceed_or_wait(cc_seq)) {
    logger().debug("{} got {} reset_session(), wait at {}",
                   conn, cc_seq, proto_crosscore.get_in_seq());
    // 等待后保留原重置范围，避免部分重置误清发送队列。
    return proto_crosscore.wait(cc_seq
    ).then([this, cc_seq, full] {
      return reset_session(cc_seq, full);
    });
  }

  logger().debug("{} got {} reset_session({})",
                 conn, cc_seq, full);
  assert(get_io_state() != io_state_t::open);
  // 两种重置都丢弃旧接收序号及其待确认量。
  reset_in();
  // 完整重置才丢弃发送队列和控制帧需求。
  if (full) {
    reset_out();
    // 本地状态清理后再通知上层对端会话已重置。
    dispatch_remote_reset();
  }
  return seastar::now();
}

// 对端重新建立会话时保留要重发的消息，双方序号从头开始。
seastar::future<> IOHandler::reset_peer_state(
    cc_seq_t cc_seq)
{
  assert(seastar::this_shard_id() == get_shard_id());
  // 按协议命令顺序等待，防止提前重置仍在使用的序号。
  if (!proto_crosscore.proceed_or_wait(cc_seq)) {
    logger().debug("{} got {} reset_peer_state(), wait at {}",
                   conn, cc_seq, proto_crosscore.get_in_seq());
    return proto_crosscore.wait(cc_seq
    ).then([this, cc_seq] {
      return reset_peer_state(cc_seq);
    });
  }

  logger().debug("{} got {} reset_peer_state()",
                 conn, cc_seq);
  assert(get_io_state() != io_state_t::open);
  // 接收方向先清零，旧确认不再适用于新会话。
  reset_in();
  // 以零为确认边界，将原来未确认的正序号消息全部转回待发队列。
  do_requeue_out_sent_up_to(0);
  // 再重置发送序号，已转移到待发队列的消息不会被清掉。
  discard_out_sent();
  return seastar::now();
}

// 按协议请求重新排入全部尚未确认的消息。
seastar::future<> IOHandler::requeue_out_sent(
    cc_seq_t cc_seq)
{
  assert(seastar::this_shard_id() == get_shard_id());
  // 若前序命令尚未执行，等待后携相同序号重新检查。
  if (!proto_crosscore.proceed_or_wait(cc_seq)) {
    logger().debug("{} got {} requeue_out_sent(), wait at {}",
                   conn, cc_seq, proto_crosscore.get_in_seq());
    return proto_crosscore.wait(cc_seq
    ).then([this, cc_seq] {
      return requeue_out_sent(cc_seq);
    });
  }

  logger().debug("{} got {} requeue_out_sent()",
                 conn, cc_seq);
  // 已取得执行顺序，此时可以修改发送队列和序号。
  do_requeue_out_sent();
  return seastar::now();
}

// 在写循环暂停时把未确认的连续后缀还原为待发送前缀。
void IOHandler::do_requeue_out_sent()
{
  assert(get_io_state() != io_state_t::open);
  // 无未确认项时保持当前发送序号不动。
  if (out_sent_msgs.empty()) {
    return;
  }

  // 回退相应条数，使重新编码时从尚未确认的首个序号开始。
  out_seq -= out_sent_msgs.size();
  logger().debug("{} requeue {} items, revert out_seq to {}",
                 conn, out_sent_msgs.size(), out_seq);
  // 逐条清除旧编码和编号，满足下一次按协商特性组帧的前提。
  for (MessageFRef& msg : out_sent_msgs) {
    msg->clear_payload();
    msg->set_seq(0);
  }
  // 旧消息必须排在故障期间新提交的消息之前。
  out_pending_msgs.insert(
      out_pending_msgs.begin(),
      std::make_move_iterator(out_sent_msgs.begin()),
      std::make_move_iterator(out_sent_msgs.end()));
  // 转移完成后清空旧槽位，避免重复重排。
  out_sent_msgs.clear();
  // 根据恢复时的状态安排写循环或通知待机协议。
  maybe_notify_out_dispatch();
}

// 用对端握手报告的消息序号限定重发范围。
seastar::future<> IOHandler::requeue_out_sent_up_to(
    cc_seq_t cc_seq,
    seq_num_t msg_seq)
{
  assert(seastar::this_shard_id() == get_shard_id());
  // 跨核命令序号决定何时执行，消息序号决定哪些消息可删除。
  if (!proto_crosscore.proceed_or_wait(cc_seq)) {
    logger().debug("{} got {} requeue_out_sent_up_to(), wait at {}",
                   conn, cc_seq, proto_crosscore.get_in_seq());
    // 等待期间同时保留两种序号，唤醒后仍需复查顺序。
    return proto_crosscore.wait(cc_seq
    ).then([this, cc_seq, msg_seq] {
      return requeue_out_sent_up_to(cc_seq, msg_seq);
    });
  }

  logger().debug("{} got {} requeue_out_sent_up_to({})",
                 conn, cc_seq, msg_seq);
  // 先过滤已确认消息，再重排其余部分。
  do_requeue_out_sent_up_to(msg_seq);
  return seastar::now();
}

// 恢复时对齐发送进度，只重发对端尚未报告收到的后缀。
void IOHandler::do_requeue_out_sent_up_to(seq_num_t seq)
{
  assert(get_io_state() != io_state_t::open);
  // 两个队列都为空才可直接采用对端序号作为下次分配的基准。
  if (out_sent_msgs.empty() && out_pending_msgs.empty()) {
    logger().debug("{} nothing to requeue, reset out_seq from {} to seq {}",
                   conn, out_seq, seq);
    out_seq = seq;
    return;
  }
  logger().debug("{} discarding sent msgs by seq {} (sent_len={}, out_seq={})",
                 conn, seq, out_sent_msgs.size(), out_seq);
  // 从最早保留的消息开始检查累计确认边界。
  while (!out_sent_msgs.empty()) {
    auto cur_seq = out_sent_msgs.front()->get_seq();
    // 无有效编号或已越过边界时停止删除，保留该项及其后缀。
    if (cur_seq == 0 || cur_seq > seq) {
      break;
    } else {
      // 已被对端确认的前缀不应再次发送。
      out_sent_msgs.pop_front();
    }
  }
  // 对剩余未确认项回退序号并插入待发队首。
  do_requeue_out_sent();
}

// 丢弃旧接收进度时同步撤销基于该进度的累计确认。
void IOHandler::reset_in()
{
  assert(get_io_state() != io_state_t::open);
  in_seq = 0;
  clear_ack_owed();
}

// 完整重置清掉可靠副本、新消息和各类待发送控制信息。
void IOHandler::reset_out()
{
  assert(get_io_state() != io_state_t::open);
  // 先重置已分配的序号和未确认副本。
  discard_out_sent();
  // 连尚未编码的排队消息也不跨完整会话重置保留。
  out_pending_msgs.clear();
  // 清除主动探测、应答时间戳及待确认的消息计数。
  need_keepalive = false;
  next_keepalive_ack = std::nullopt;
  clear_ack_owed();
}

// 仅放弃已编号的发送历史，待发队列由调用者决定是否保留。
void IOHandler::discard_out_sent()
{
  assert(get_io_state() != io_state_t::open);
  out_seq = 0;
  out_sent_msgs.clear();
}

// 被动接入传递有值的替换标志，即使为假也会走接入回调。
seastar::future<>
IOHandler::dispatch_accept(
    cc_seq_t cc_seq,
    seastar::shard_id new_sid,
    ConnectionFRef conn_fref,
    bool is_replace)
{
  return to_new_sid(cc_seq, new_sid, std::move(conn_fref), is_replace);
}

// 主动连接以空可选值区分于未发生替换的被动接入。
seastar::future<>
IOHandler::dispatch_connect(
    cc_seq_t cc_seq,
    seastar::shard_id new_sid,
    ConnectionFRef conn_fref)
{
  return to_new_sid(cc_seq, new_sid, std::move(conn_fref), std::nullopt);
}

// 返回旧分片排空任务门，让仍引用旧上下文的回调先结束。
seastar::future<>
IOHandler::cleanup_prv_shard(seastar::shard_id prv_sid)
{
  assert(seastar::this_shard_id() == get_shard_id());
  // 清理必须在旧门和定时器的所属分片执行。
  return seastar::smp::submit_to(prv_sid, [this] {
    logger().debug("{} got cleanup_prv_shard()", conn);
    assert(maybe_prv_shard_states != nullptr);
    // 取走待清理对象并用延续保持其生命周期。
    auto ref_prv_states = std::move(maybe_prv_shard_states);
    auto &prv_states = *ref_prv_states;
    // 等门内任务结束后核验读写循环均已退出。
    return prv_states.close(
    ).then([ref_prv_states=std::move(ref_prv_states)] {
      ceph_assert_always(ref_prv_states->assert_closed_and_exit());
    });
  }).then([this] {
    // 返回当前分片时不应再残留待清理上下文。
    ceph_assert_always(maybe_prv_shard_states == nullptr);
  });
}

// 把一次握手交付分成旧分片移交和目标分片接管两个有序步骤。
seastar::future<>
IOHandler::to_new_sid(
    cc_seq_t cc_seq,
    seastar::shard_id new_sid,
    ConnectionFRef conn_fref,
    std::optional<bool> is_replace)
{
  ceph_assert_always(seastar::this_shard_id() == get_shard_id());
  // 先等待此前协议命令，避免交接越过旧套接字的停用。
  if (!proto_crosscore.proceed_or_wait(cc_seq)) {
    logger().debug("{} got {} to_new_sid(), wait at {}",
                   conn, cc_seq, proto_crosscore.get_in_seq());
    // 等待时持有跨核连接引用，恢复后仍用原来的目标和接入标志。
    return proto_crosscore.wait(cc_seq
    ).then([this, cc_seq, new_sid, is_replace,
            conn_fref=std::move(conn_fref)]() mutable {
      return to_new_sid(cc_seq, new_sid, std::move(conn_fref), is_replace);
    });
  }

  // 可选值是否存在决定接入方向，内部布尔值只表示是否替换。
  bool is_accept_or_connect = is_replace.has_value();
  logger().debug("{} got {} to_new_sid_1(new_sid={}, {}) at {}",
                 conn, cc_seq, new_sid,
                 fmt::format("{}",
                   is_accept_or_connect ?
                   (*is_replace ? "accept(replace)" : "accept(!replace)") :
                   "connect"),
                 io_stat_printer{*this});
  // 协议已连续预留两个序号，第二个由目标分片消费。
  auto next_cc_seq = ++cc_seq;

  // 已停用的连接跳过使用者迁移通知，但仍需完成内部交接。
  if (get_io_state() != io_state_t::drop) {
    ceph_assert_always(conn_ref);
    // 只有执行分片确实变化，才要求使用者放弃在原分片操作连接。
    if (new_sid != seastar::this_shard_id()) {
      // 同步回调可以主动停用连接，返回后不能沿用之前的状态判断。
      dispatchers.ms_handle_shard_change(conn_ref, new_sid, is_accept_or_connect);
      // user can make changes
    }
  } else {
    // it is possible that both io_handler and protocolv2 are
    // trying to close each other from different cores simultaneously.
    assert(!protocol_is_connected);
  }

  // 再查丢弃状态，避免把刚被回调停用的连接标成已连接。
  if (get_io_state() != io_state_t::drop) {
    // 接入替换允许沿用已连接标记，主动连接则必须从断开状态开始。
    if (is_accept_or_connect) {
      // protocol_is_connected can be from true to true here if the replacing is
      // happening to a connected connection.
    } else {
      ceph_assert_always(protocol_is_connected == false);
    }
    // 在新分片建连回调前发布连接标记，此时尚不能读写套接字。
    protocol_is_connected = true;
  } else {
    assert(!protocol_is_connected);
  }

  bool is_dropped = false;
  // 记录交接前是否已停用，决定哪个分片负责收尾。
  if (get_io_state() == io_state_t::drop) {
    is_dropped = true;
  }
  // 开放态仍可能直接访问装配器，禁止在此时切换。
  ceph_assert_always(get_io_state() != io_state_t::open);

  // apply the switching atomically
  ceph_assert_always(conn_ref);
  // 在旧分片解除本地共享包装，目标分片将从跨核引用重建。
  conn_ref.reset();
  auto prv_sid = get_shard_id();
  // 上一次迁移的旧上下文必须已被取走，不能覆盖未清理的对象。
  ceph_assert_always(maybe_prv_shard_states == nullptr);
  // 保留旧门和等待信号，让旧循环继续引用自己的上下文。
  maybe_prv_shard_states = std::move(shard_states);
  // 新上下文继承暂停或停用状态，旧上下文转为已迁出。
  shard_states = shard_states_t::create_from_previous(
      *maybe_prv_shard_states, new_sid);
  // broadcast shard change to all the io waiters, atomically.
  // 唤醒各来源中等待序号的提交者，让它们重新查找目标，保留序号进度。
  io_crosscore.reset_wait();
  // publish the new shard last, senders may switch to it right away
  // 所有上下文就绪后最后发布原子分片号，发送者此后可能立即到达。
  current_sid = new_sid;

  // 交接期间不再操作旧分片的本地连接引用，跨核引用随任务移交。
  return seastar::smp::submit_to(new_sid,
      [this, next_cc_seq, is_dropped, prv_sid, is_replace, conn_fref=std::move(conn_fref)]() mutable {
    logger().debug("{} got {} to_new_sid_2(prv_sid={}, is_dropped={}, {}) at {}",
                   conn, next_cc_seq, prv_sid, is_dropped,
                   fmt::format("{}",
                     is_replace.has_value() ?
                     (*is_replace ? "accept(replace)" : "accept(!replace)") :
                     "connect"),
                   io_stat_printer{*this});

    ceph_assert_always(seastar::this_shard_id() == get_shard_id());
    ceph_assert_always(get_io_state() != io_state_t::open);
    ceph_assert_always(!maybe_dropped_sid.has_value());
    // 消费预留的第二个序号，让后续协议命令排在交接之后。
    ceph_assert_always(proto_crosscore.proceed_or_wait(next_cc_seq));

    // 若迁移前已停用，新门创建时就已关闭，不能再投递后台清理。
    if (is_dropped) {
      ceph_assert_always(get_io_state() == io_state_t::drop);
      ceph_assert_always(shard_states->assert_closed_and_exit());
      // 记录遗留循环所在分片，让退出等待和最终关闭回到那里。
      maybe_dropped_sid = prv_sid;
      // cleanup_prv_shard() will be done in a follow-up close_io()
    } else {
      // possible at io_state_t::drop

      // previous shard is not cleaned,
      // but close_io() is responsible to clean up the current shard,
      // so cleanup the previous shard here.
      // 正常交接由新门跟踪旧分片清理，最终关门也会等待这项工作。
      shard_states->dispatch_in_background(
          "cleanup_prv_sid", conn, [this, prv_sid] {
        return cleanup_prv_shard(prv_sid);
      });
      // 检查跨迁移保留的输出，旧写循环已不能继续消费它们。
      maybe_notify_out_dispatch();
    }

    ceph_assert_always(!conn_ref);
    // assign even if already dropping
    // 即使已停用也重建本地引用，后续关闭路径会统一解除。
    conn_ref = make_local_shared_foreign(std::move(conn_fref));

    // 交接过程中可能再次停用，只有仍有效才广播建连事件。
    if (get_io_state() != io_state_t::drop) {
      if (is_replace.has_value()) {
        // 在目标分片传递原分片编号及是否发生替换。
        dispatchers.ms_handle_accept(conn_ref, prv_sid, *is_replace);
      } else {
        // 主动建连只需告诉使用者旧归属，后续收发由当前分片负责。
        dispatchers.ms_handle_connect(conn_ref, prv_sid);
      }
      // user can make changes
    }
  });
}

// 首次接入尚未开放读写，直接把初始上下文换到套接字分片。
seastar::future<> IOHandler::set_accepted_sid(
    cc_seq_t cc_seq,
    seastar::shard_id sid,
    ConnectionFRef conn_fref)
{
  assert(seastar::this_shard_id() == get_shard_id());
  // 只允许替换仍在等待握手的初始状态。
  assert(get_io_state() == io_state_t::delay);
  ceph_assert_always(conn_ref);
  // 本地引用在原分片解除，无需迁移活跃的读写任务。
  conn_ref.reset();
  assert(maybe_prv_shard_states == nullptr);
  shard_states.reset();
  // 在发布分片号前准备好目标分片的延迟上下文。
  shard_states = shard_states_t::create(sid, io_state_t::delay);
  current_sid = sid;
  logger().debug("{} send {} set_accepted_sid() to core {}", conn, cc_seq, sid);
  // 将跨核引用送到目标分片，供后续事件构造本地引用。
  return seastar::smp::submit_to(sid,
      [this, cc_seq, conn_fref=std::move(conn_fref)]() mutable {
    // must be the first to proceed
    // 这是新接入连接的第一条协议命令，不应等待前序操作。
    ceph_assert_always(proto_crosscore.proceed_or_wait(cc_seq));

    logger().debug("{} set accepted sid", conn);
    ceph_assert_always(seastar::this_shard_id() == get_shard_id());
    ceph_assert_always(get_io_state() == io_state_t::delay);
    assert(maybe_prv_shard_states == nullptr);
    ceph_assert_always(!conn_ref);
    // 只完成引用重建，正式接入事件还要等待握手交付。
    conn_ref = make_local_shared_foreign(std::move(conn_fref));
  });
}

// 关闭路径按需广播一次本地连接重置。
void IOHandler::dispatch_reset(bool is_replace)
{
  ceph_assert_always(get_io_state() == io_state_t::drop);
  // 主动停用或已经广播过的连接不再通知。
  if (!need_dispatch_reset) {
    return;
  }
  // 回调前先清除资格，防止使用者重入时重复通知。
  need_dispatch_reset = false;
  ceph_assert_always(conn_ref);

  // 保留本地连接引用直到所有回调已取得所需信息。
  dispatchers.ms_handle_reset(conn_ref, is_replace);
  // user can make changes
}

// 将完整会话重置与本地连接关闭分开通知。
void IOHandler::dispatch_remote_reset()
{
  // 已经丢弃的连接不再向使用者报告远端重置。
  if (get_io_state() == io_state_t::drop) {
    return;
  }
  ceph_assert_always(conn_ref);

  // 回调可能修改连接状态，调用前必须仍持有本地引用。
  dispatchers.ms_handle_remote_reset(conn_ref);
  // user can make changes
}

// 消费独立确认帧或消息头捎带的累计确认。
void IOHandler::ack_out_sent(seq_num_t seq)
{
  // 有损策略不保留重发副本，因此无需处理确认。
  if (conn.policy.lossy) {  // lossy connections don't keep sent messages
    return;
  }
  // 按序释放不超过确认值的队首项，重复或较旧的确认不会多删。
  while (!out_sent_msgs.empty() &&
         out_sent_msgs.front()->get_seq() <= seq) {
    logger().trace("{} got ack seq {} >= {}, pop {}",
                   conn, seq, out_sent_msgs.front()->get_seq(),
                   *out_sent_msgs.front());
    out_sent_msgs.pop_front();
  }
}

// 为新接纳的可靠消息累计确认需求，优先给反向消息捎带的机会。
void IOHandler::note_ack_owed(std::size_t msg_size)
{
  // 以首条尚未确认的消息为起点，连续到达不会延后期限。
  if (ack_left == 0) {
    ack_owed_since = seastar::lowres_clock::now();
  }
  // 即使已经需要发送确认，也要继续统计到组批为止。
  ++ack_left;
  ack_left_bytes += msg_size;
  // 已通知写循环时不重复调度。
  if (ack_due) {
    return;
  }
  // 延迟为零立即安排输出，有待发消息时仍可捎带。
  if (ack_delay == std::chrono::milliseconds::zero()) {
    // ack every message, unless a message is pending to carry it
    set_ack_due();
  // 条数或逻辑字节数任一达到上限就提前调度确认。
  } else if (ack_left >= ack_max_pending_msgs ||
             ack_left_bytes >= ack_max_pending_bytes) {
    // bound what the peer keeps for resending
    set_ack_due();
  } else {
    // the next message written will carry the ack
    // 未触及上限时按首条消息的绝对期限安排回调。
    shard_states->arm_ack_timer(ack_owed_since + ack_delay, [this] {
      on_ack_timer();
    });
  }
}

// 定时器可能属于已捎带确认的上一批，到期后必须复核。
void IOHandler::on_ack_timer()
{
  assert(seastar::this_shard_id() == get_shard_id());
  // 已离开开放态、没有欠账或已安排输出时忽略此次触发。
  if (get_io_state() != io_state_t::open || ack_left == 0 || ack_due) {
    // carried by a message meanwhile, or already due
    return;
  }
  // 用当前批次的起点重新计算截止时间。
  auto due = ack_owed_since + ack_delay;
  // 若上一批已清零且新批次更晚才开始，改按新期限计时。
  if (seastar::lowres_clock::now() < due) {
    // carried meanwhile, and owed again since
    shard_states->arm_ack_timer(due, [this] { on_ack_timer(); });
    return;
  }
  logger().debug("{} no message carried the ack of {} messages within {}ms",
                 conn, ack_left, ack_delay.count());
  // 等待期已满，不能再无限等候反向业务消息。
  set_ack_due();
}

// 把尚可延迟的确认改为可独立触发写循环的输出。
void IOHandler::set_ack_due()
{
  ack_due = true;
  // 唤醒输出路径，实际采用独立帧还是捎带取决于组批时的队列。
  notify_out_dispatch();
}

// 一次清除条数、逻辑字节数和到期标志，旧定时器自行复核。
void IOHandler::clear_ack_owed()
{
  ack_left = 0;
  ack_left_bytes = 0;
  ack_due = false;
}

// 唯一写循环反复检查启动时的分片上下文，按当前状态写入、等待或退出。
seastar::future<>
IOHandler::do_out_dispatch(shard_states_t &ctx)
{
  return seastar::repeat([this, &ctx] {
    // 使用捕获的上下文判断旧循环是否已迁出，避免误用新分片的开放状态。
    switch (ctx.get_io_state()) {
     case io_state_t::open: {
      // 队列暂空时先刷出装配器已有数据，再决定能否退出。
      if (unlikely(!is_out_queued())) {
        // try exit open dispatching
        return frame_assembler->flush<false>(
        ).then([this, &ctx] {
          // 刷新让出了执行权，若状态改变或新输出已入队，回到循环重新判断。
          if (ctx.get_io_state() != io_state_t::open || is_out_queued()) {
            return seastar::make_ready_future<stop_t>(stop_t::no);
          }
          // still nothing pending to send after flush,
          // open dispatching can ONLY stop now
          // 确认仍开放且没有遗漏输出后才释放写循环资格。
          ctx.exit_out_dispatching("exit-open", conn);
          return seastar::make_ready_future<stop_t>(stop_t::yes);
        });
      }

      // 取走本批心跳需求并清零，让异步写入期间的新请求留给下一批。
      auto require_keepalive = need_keepalive;
      need_keepalive = false;
      // 取走待回显时间戳，后续心跳可以独立产生新的应答需求。
      auto maybe_keepalive_ack = next_keepalive_ack;
      next_keepalive_ack = std::nullopt;
      // whatever is written now acks all messages read so far: a message
      // carries it in its header, otherwise an ack frame is written
      // 即使未到延迟期限，只要本批已有输出就一并确认全部已收消息。
      auto to_ack = ack_left;
      assert(to_ack == 0 || in_seq > 0);
      // 组批前清零统计，异步写入期间新收到的消息计入下一批。
      clear_ack_owed();
#ifdef UNIT_TESTS_BUILT
      auto ret = sweep_out_pending_msgs_to_sent(
          require_keepalive, maybe_keepalive_ack, to_ack > 0);
      return frame_assembler->intercept_frames(ret.tags, true
      ).then([this, bl=std::move(ret.bl)]() mutable {
        return frame_assembler->write<false>(std::move(bl));
      }
#else
      auto bl = sweep_out_pending_msgs_to_sent(
          require_keepalive, maybe_keepalive_ack, to_ack > 0);
      return frame_assembler->write<false>(std::move(bl)
#endif
      ).then([this, &ctx] {
        // 异步写入返回时若已离开开放态，先尝试刷新再按新状态收尾。
        if (ctx.get_io_state() != io_state_t::open) {
          return frame_assembler->flush<false>(
          ).then([] {
            return seastar::make_ready_future<stop_t>(stop_t::no);
          });
        }

        // FIXME: may leak a flush if state is changed after return and before
        // the next repeat body.
        // 正常写入后继续取下一批，直到队列为空并完成刷新。
        return seastar::make_ready_future<stop_t>(stop_t::no);
      });
     }
     // 延迟时仅停止使用装配器，保留写循环资格等待重新开放。
     case io_state_t::delay:
      // delay out dispatching until open
      // 先让协议取回旧装配器，避免协议和写循环互相等待。
      ctx.notify_out_dispatching_stopped("delay...", conn);
      // 状态变化后重走分支，可能恢复发送，也可能需要退出。
      return ctx.wait_state_change(
      ).then([] { return stop_t::no; });
     // 已停用时彻底退出，不再等待后续握手。
     case io_state_t::drop:
      ctx.exit_out_dispatching("dropped", conn);
      return seastar::make_ready_future<stop_t>(stop_t::yes);
     // 已迁出时只清理旧循环，目标分片自行接续队列。
     case io_state_t::switched:
      ctx.exit_out_dispatching("switched", conn);
      return seastar::make_ready_future<stop_t>(stop_t::yes);
     default:
      // 未定义的状态没有安全的写入或退出方式。
      ceph_abort_msg("impossible");
    }
  }).handle_exception_type([this, &ctx](const std::system_error& e) {
    // 按出错循环自己的上下文判断是否仍负责上报故障。
    auto io_state = ctx.get_io_state();
    // 仅断管、连接重置和协商失败进入这里的恢复流程。
    if (e.code() != std::errc::broken_pipe &&
        e.code() != std::errc::connection_reset &&
        e.code() != error::negotiation_failure) {
      logger().error("{} do_out_dispatch(): unexpected error at {} -- {}",
                     conn, io_state, e.what());
      // 其余系统错误被视为未预期错误并终止进程。
      ceph_abort();
    }

    // 仍在开放态才发起故障转换，避免重复上报另一方向触发的停用。
    if (io_state == io_state_t::open) {
      // 分配协议通知序号，防止跨核故障通知越过更早的事件。
      auto cc_seq = proto_crosscore.prepare_submit();
      logger().info("{} do_out_dispatch(): fault at {}, {}, going to delay -- {}, "
                    "send {} notify_out_fault()",
                    conn, io_state, io_stat_printer{*this}, e.what(), cc_seq);
      std::exception_ptr eptr;
      // 将捕获的系统错误转为可随异步任务传递的异常指针。
      try {
        throw e;
      } catch(...) {
        eptr = std::current_exception();
      }
      // 先暂停收发并停用套接字，再让协议决定重连、待机或关闭。
      do_set_io_state(io_state_t::delay);
      // 用当前门跟踪故障通知，使清理等待通知任务结束。
      shard_states->dispatch_in_background(
          "notify_out_fault(out)", conn, [this, cc_seq, eptr] {
        // 在拥有队列的分片取快照，协议分片只读取副本。
        auto states = get_states();
        return seastar::smp::submit_to(
            conn.get_messenger_shard_id(), [this, cc_seq, eptr, states] {
          // 向握手监听者说明写侧故障及当时的待发和未确认状态。
          return handshake_listener->notify_out_fault(
              cc_seq, "do_out_dispatch", eptr, states);
        });
      });
    } else {
      if (io_state != io_state_t::switched) {
        logger().info("{} do_out_dispatch(): fault at {}, {} -- {}",
                      conn, io_state, io_stat_printer{*this}, e.what());
      } else {
        logger().info("{} do_out_dispatch(): fault at {} -- {}",
                      conn, io_state, e.what());
      }
    }

    // 重新检查原上下文，延迟则等待，停用或迁出则结束写循环。
    return do_out_dispatch(ctx);
  });
}

// 重排或迁移后仅在确有可调度工作时通知写侧。
void IOHandler::maybe_notify_out_dispatch()
{
  ceph_assert_always(seastar::this_shard_id() == get_shard_id());
  // 单纯保留未确认副本并不要求立刻重发。
  if (is_out_queued()) {
    notify_out_dispatch();
  }
}

// 将协议唤醒和本地写循环调度分开，已有循环时也可能需要唤醒协议。
void IOHandler::notify_out_dispatch()
{
  ceph_assert_always(seastar::this_shard_id() == get_shard_id());
  assert(is_out_queued());
  // 只有协议在延迟期间订阅输出通知时才跨核报告。
  if (need_notify_out) {
    auto cc_seq = proto_crosscore.prepare_submit();
    logger().debug("{} send {} notify_out()",
                   conn, cc_seq);
    // 通知由本地任务门跟踪，关闭时不会遗漏在途回调。
    shard_states->dispatch_in_background(
        "notify_out", conn, [this, cc_seq] {
      // 回信使分片检查协议是否仍在待机。
      return seastar::smp::submit_to(
          conn.get_messenger_shard_id(), [this, cc_seq] {
        // 由协议结合服务端策略决定是否重新拨号。
        return handshake_listener->notify_out(cc_seq);
      });
    });
  }
  // 在同一分片检查并占用唯一写循环名额，已有循环时复用它。
  if (shard_states->try_enter_out_dispatching(conn)) {
    // 后台执行直到循环退出，门关闭时等待整个异步链。
    shard_states->dispatch_in_background(
        "do_out_dispatch", conn, [this] {
      // 传入启动时的上下文，使迁移前的循环能够看到迁出状态。
      return do_out_dispatch(*shard_states);
    });
  }
}

// 读完已获额度的消息帧，核验接收进度后把消息所有权交给分发链。
seastar::future<>
IOHandler::read_message(
    shard_states_t &ctx,
    utime_t throttle_stamp,
    std::size_t msg_size)
{
  // 允许对端在帧尾撤销消息，此时读操作会以空载荷结束。
  return frame_assembler->read_frame_payload<false>(true
  ).then([this, throttle_stamp, msg_size, &ctx](auto payload) {
    // 读取载荷期间若已停止收发，就不能把结果交给上层。
    if (unlikely(ctx.get_io_state() != io_state_t::open)) {
      logger().debug("{} triggered {} during read_message()",
                     conn, ctx.get_io_state());
      abort_protocol();
    }

    // 对端撤销的是这一帧，消费完帧后仍可继续读取下一帧。
    if (payload == nullptr) {
      // The sender aborted the message frame late (e.g. the kernel client
      // revoking an in-flight osd op to resend it after an osdmap change).
      // The frame has been consumed from the wire; drop it and release the
      // policy throttle budget taken for it (the classic messenger does the
      // same via reset_throttle()).
      logger().debug("{} read_message: message frame aborted by the sender,"
                     " skipping", conn);
      // 只归还实际申请过的非零字节额度，撤销帧不进入正常分发路径。
      if (conn.policy.throttler_bytes && msg_size) {
        conn.policy.throttler_bytes->put(msg_size);
      }
      // 跳过解码、更新序号和确认，直接结束本轮读取。
      return seastar::now();
    }

    // 记录载荷到达时间，与取得额度和完成解码的时刻区分。
    utime_t recv_stamp{seastar::lowres_system_clock::now()};

    // we need to get the size before std::moving segments data
    // 在移动各段之前解出消息帧并保存二版头部。
    auto msg_frame = MessageFrame::Decode(*payload);
    // XXX: paranoid copy just to avoid oops
    ceph_msg_header2 current_header = msg_frame.header();

    logger().trace("{} got {} + {} + {} byte message,"
                   " envelope type={} src={} off={} seq={}",
                   conn,
                   msg_frame.front_len(),
                   msg_frame.middle_len(),
                   msg_frame.data_len(),
                   (uint16_t)current_header.type,
                   conn.get_peer_name(),
                   (uint16_t)current_header.data_off,
                   (uint32_t)current_header.seq);

    // 用实际段长度和握手确认的对端身份重建通用消息头。
    ceph_msg_header header{current_header.seq,
                           current_header.tid,
                           current_header.type,
                           current_header.priority,
                           current_header.version,
                           ceph_le32(msg_frame.front_len()),
                           ceph_le32(msg_frame.middle_len()),
                           ceph_le32(msg_frame.data_len()),
                           current_header.data_off,
                           conn.get_peer_name(),
                           current_header.compat_version,
                           current_header.reserved,
                           ceph_le32(0)};
    // 将二版标志传给通用解码器，未携带的旧尾部校验字段填零。
    ceph_msg_footer footer{ceph_le32(0), ceph_le32(0),
                           ceph_le32(0), ceph_le64(0), current_header.flags};

    // 按消息类型解码三个载荷段，此时取得的是裸消息指针。
    Message *message = decode_message(nullptr, 0, header, footer,
        msg_frame.front(), msg_frame.middle(), msg_frame.data(), nullptr);
    // 解码失败不能推进接收进度，抛错交给读循环的故障路径。
    if (!message) {
      logger().warn("{} decode message failed", conn);
      abort_in_fault();
    }

    // store reservation size in message, so we don't get confused
    // by messages entering the dispatch queue through other paths.
    // 在消息上记录本帧预留的逻辑字节数，赋值本身不会归还额度。
    message->set_dispatch_throttle_size(msg_size);

    // 分别标记限流结束、载荷到达及通用解码完成的时刻。
    message->set_throttle_stamp(throttle_stamp);
    message->set_recv_stamp(recv_stamp);
    message->set_recv_complete_stamp(utime_t{seastar::lowres_system_clock::now()});

    // check received seq#.  if it is old, drop the message.
    // note that incoming messages may skip ahead.  this is convenient for the
    // client side queueing because messages can't be renumbered, but the (kernel)
    // client will occasionally pull a message out of the sent queue to send
    // elsewhere.  in that case it doesn't matter if we "got" it or not.
    uint64_t cur_seq = in_seq;
    // 小于或等于接收进度的消息不能再次交给上层。
    if (message->get_seq() <= cur_seq) {
      logger().error("{} got old message {} <= {} {}, discarding",
                     conn, message->get_seq(), cur_seq, *message);
      // 只有协商了重连序号特性并启用严格检查时才对旧消息触发断言。
      if (HAVE_FEATURE(conn.features, RECONNECT_SEQ) &&
          local_conf()->ms_die_on_old_message) {
        ceph_assert(0 == "old msgs despite reconnect_seq feature");
      }
      // 此处早于下方的智能引用接管，也不会处理旧帧中捎带的确认。
      return seastar::now();
    // 跳号时先报告缺口，默认路径仍可接纳更大的序号。
    } else if (message->get_seq() > cur_seq + 1) {
      logger().error("{} missed message? skipped from seq {} to {}",
                     conn, cur_seq, message->get_seq());
      // 配置要求严格连续时才对跳号触发断言。
      if (local_conf()->ms_die_on_skipped_message) {
        ceph_assert(0 == "skipped incoming seq");
      }
    }

    // note last received message.
    // 分发前即推进传输层接收进度，上层请求尚未执行完毕。
    in_seq = message->get_seq();
    if (conn.policy.lossy) {
      logger().debug("{} <== #{} === {} ({})",
                     conn,
                     message->get_seq(),
                     *message,
                     message->get_type());
    } else {
      logger().debug("{} <== #{},{} === {} ({})",
                     conn,
                     message->get_seq(),
                     (uint32_t)current_header.ack_seq,
                     *message,
                     message->get_type());
    }

    // notify ack
    // 只为保留重发副本的可靠会话累计反向确认。
    if (!conn.policy.lossy) {
      note_ack_owed(msg_size);
    }

    // 同一帧还可能确认本端先前发出的消息，按其确认值释放副本。
    ack_out_sent(current_header.ack_seq);

    // TODO: change MessageRef with seastar::shared_ptr
    // 接管解码器给出的已有引用，不额外增加一次引用计数。
    auto msg_ref = MessageRef{message, false};
    assert(ctx.get_io_state() == io_state_t::open);
    assert(get_io_state() == io_state_t::open);
    // 上层接收回调需要当前分片有效的本地连接引用。
    ceph_assert_always(conn_ref);

    // throttle the reading process by the returned future
    // 读循环只等待认领者返回的流控信号，业务可由上层转到后台继续。
    return dispatchers.ms_dispatch(conn_ref, std::move(msg_ref));
    // user can make changes
  });
}

// 在开放态登记唯一读循环，直至错误或停用使其退出。
void IOHandler::do_in_dispatch()
{
  // 先建立退出信号，让协议在关闭时能等待这条读链。
  shard_states->enter_in_dispatching();
  // 由门跟踪整个读取过程，捕获本轮上下文供迁移后的退出使用。
  shard_states->dispatch_in_background(
      "do_in_dispatch", conn, [this, &ctx=*shard_states] {
    // 每轮等待当前帧处理完毕，再读取下一帧的前导。
    return seastar::keep_doing([this, &ctx] {
      return frame_assembler->read_main_preamble<false>(
      ).then([this, &ctx](auto ret) {
        // 按帧标签分流，只有普通消息走策略限流和上层分发。
        switch (ret.tag) {
          case Tag::MESSAGE: {
            // 从前导中的分段长度计算载荷字节数，无须先读入整个消息。
            size_t msg_size = get_msg_size(*ret.rx_frame_asm);
            return seastar::futurize_invoke([this] {
              // throttle_message() logic
              // 未配置消息条数限流时直接进入字节额度检查。
              if (!conn.policy.throttler_messages) {
                return seastar::now();
              }
              // TODO: message throttler
              // 条数限流尚未实现，配置该指针会终止进程。
              ceph_abort_msg("TODO");
              return seastar::now();
            }).then([this, msg_size] {
              // throttle_bytes() logic
              // 没有字节限流器时不申请额度。
              if (!conn.policy.throttler_bytes) {
                return seastar::now();
              }
              // 零长度载荷无需等待字节额度。
              if (!msg_size) {
                return seastar::now();
              }
              logger().trace("{} wants {} bytes from policy throttler {}/{}",
                             conn, msg_size,
                             conn.policy.throttler_bytes->get_current(),
                             conn.policy.throttler_bytes->get_max());
              // 异步取得本帧所需字节数后才能继续读取载荷。
              return conn.policy.throttler_bytes->get(msg_size);
            }).then([this, msg_size, &ctx] {
              // TODO: throttle_dispatch_queue() logic
              // 记录通过策略限流的时刻，此处尚未增加单独的分发队列限流。
              utime_t throttle_stamp{seastar::lowres_system_clock::now()};
              // 将分片上下文、时间和额度一并交给消息读取与分发过程。
              return read_message(ctx, throttle_stamp, msg_size);
            });
          }
          // 独立确认帧只影响本端待确认队列，不触发上层消息回调。
          case Tag::ACK:
            return frame_assembler->read_frame_payload<false>(
            ).then([this](auto payload) {
              // handle_message_ack() logic
              // 从控制帧载荷取出对端累计确认的消息序号。
              auto ack = AckFrame::Decode(payload->back());
              logger().debug("{} GOT AckFrame: seq={}", conn, ack.seq());
              // 与普通消息头捎带的确认共用释放逻辑。
              ack_out_sent(ack.seq());
            });
          // 收到心跳请求时读取对端发送时间，供下一批输出回显。
          case Tag::KEEPALIVE2:
            return frame_assembler->read_frame_payload<false>(
            ).then([this](auto payload) {
              // handle_keepalive2() logic
              auto keepalive_frame = KeepAliveFrame::Decode(payload->back());
              logger().debug("{} GOT KeepAliveFrame: timestamp={}",
                             conn, keepalive_frame.timestamp());
              // notify keepalive ack
              // 尚未发送的应答只保存最新一次探测时间。
              next_keepalive_ack = keepalive_frame.timestamp();
              // 仅当此回调仍在当前收发分片才直接启动写循环。
              if (seastar::this_shard_id() == get_shard_id()) {
                notify_out_dispatch();
              }

              // 本地活性记录使用当前系统时间，独立于要回显的对端时间。
              last_keepalive = seastar::lowres_system_clock::now();
            });
          // 心跳应答携带本端先前发送的探测时间戳。
          case Tag::KEEPALIVE2_ACK:
            return frame_assembler->read_frame_payload<false>(
            ).then([this](auto payload) {
              // handle_keepalive2_ack() logic
              auto keepalive_ack_frame = KeepAliveFrameAck::Decode(payload->back());
              // 将回显值转换为连接接口所用的低分辨率系统时钟时间点。
              auto _last_keepalive_ack =
                seastar::lowres_system_clock::time_point{keepalive_ack_frame.timestamp()};
              // 更新最近得到应答的探测时间，供上层判断心跳进度。
              set_last_keepalive_ack(_last_keepalive_ack);
              logger().debug("{} GOT KeepAliveFrameAck: timestamp={}",
                             conn, _last_keepalive_ack);
            });
          // 开放态收到其他标签无法按消息阶段继续解码。
          default: {
            logger().warn("{} do_in_dispatch() received unexpected tag: {}",
                          conn, static_cast<uint32_t>(ret.tag));
            // 把非法标签转为协议错误，统一退出读循环。
            abort_in_fault();
          }
        }
      });
    }).handle_exception([this, &ctx](std::exception_ptr eptr) {
      // 保留原异常供跨核传递，先提取标准异常的说明。
      const char *e_what;
      try {
        std::rethrow_exception(eptr);
      } catch (std::exception &e) {
        e_what = e.what();
      }

      // 以本次读循环的上下文判断还有没有上报故障的责任。
      auto io_state = ctx.get_io_state();
      // 仍开放才发起状态变化，写侧或关闭路径已停用时无需重复上报。
      if (io_state == io_state_t::open) {
        auto cc_seq = proto_crosscore.prepare_submit();
        logger().info("{} do_in_dispatch(): fault at {}, {}, going to delay -- {}, "
                      "send {} notify_out_fault()",
                      conn, io_state, io_stat_printer{*this}, e_what, cc_seq);
        // 先转为延迟并停用套接字，阻止写侧继续使用出错连接。
        do_set_io_state(io_state_t::delay);
        // 将异步故障通知纳入本地门的清理范围。
        shard_states->dispatch_in_background(
            "notify_out_fault(in)", conn, [this, cc_seq, eptr] {
          // 复制接收进度和输出状态，避免协议分片直接查看收发队列。
          auto states = get_states();
          // 回到信使分片按通知序号交给握手状态机。
          return seastar::smp::submit_to(
              conn.get_messenger_shard_id(), [this, cc_seq, eptr, states] {
            // 读写故障共用通知接口，阶段名称标明此次异常来自接收路径。
            return handshake_listener->notify_out_fault(
                cc_seq, "do_in_dispatch", eptr, states);
          });
        });
      } else {
        if (io_state != io_state_t::switched) {
          logger().info("{} do_in_dispatch(): fault at {}, {} -- {}",
                        conn, io_state, io_stat_printer{*this}, e_what);
        } else {
          logger().info("{} do_in_dispatch(): fault at {} -- {}",
                        conn, io_state, e_what);
        }
      }
    }).finally([&ctx] {
      // 无论哪一侧先停用套接字，最终都由本读循环兑现自己的退出信号。
      ctx.exit_in_dispatching();
    });
  });
}

// 按协议顺序执行最终关闭，先交付可选重置事件再释放本地引用。
seastar::future<>
IOHandler::close_io(
    cc_seq_t cc_seq,
    bool is_dispatch_reset,
    bool is_replace)
{
  ceph_assert_always(seastar::this_shard_id() == get_shard_id());
  // 等待此前的迁移和状态更新，避免在丢弃命令前关闭任务门。
  if (!proto_crosscore.proceed_or_wait(cc_seq)) {
    logger().debug("{} got {} close_io(), wait at {}",
                   conn, cc_seq, proto_crosscore.get_in_seq());
    // 保存是否通知和是否替换两个独立标志，唤醒后重新检查顺序。
    return proto_crosscore.wait(cc_seq
    ).then([this, cc_seq, is_dispatch_reset, is_replace] {
      return close_io(cc_seq, is_dispatch_reset, is_replace);
    });
  }

  logger().debug("{} got {} close_io(reset={}, replace={})",
                 conn, cc_seq, is_dispatch_reset, is_replace);
  // 最终清理只允许在已禁止新收发的状态下进行。
  ceph_assert_always(get_io_state() == io_state_t::drop);

  // 协议要求通知时仍由分发函数检查本地主动停用标志。
  if (is_dispatch_reset) {
    dispatch_reset(is_replace);
  }

  ceph_assert_always(conn_ref);
  // 在最后一次用户回调后解除收发处理器持有的连接引用。
  conn_ref.reset();

  // cannot be running in parallel with to_new_sid()
  // 迁移前已停用时新门早已关闭，应等待旧分片遗留的任务。
  if (maybe_dropped_sid.has_value()) {
    assert(shard_states->assert_closed_and_exit());
    auto prv_sid = *maybe_dropped_sid;
    // 在原分片销毁旧上下文，并把完成信号返回协议侧。
    return cleanup_prv_shard(prv_sid);
  } else {
    // 普通关闭等待当前门内的收发、协议通知和可能的旧分片清理。
    return shard_states->close(
    ).then([this] {
      std::ignore = this; // as we are 'assert'ing, not ceph_assert'ing
      // 门已排空，此时不应再有循环或退出承诺残留。
      assert(shard_states->assert_closed_and_exit());
    });
  }
}

/*
 * IOHandler::shard_states_t
 */

// 宣告写循环已让出套接字，延迟状态下循环本身仍可存活。
void
IOHandler::shard_states_t::notify_out_dispatching_stopped(
    const char *what, SocketConnection &conn)
{
  assert(seastar::this_shard_id() == sid);
  // 只有离开开放态时仍有写循环才会创建这个等待信号。
  if (unlikely(out_exit_dispatching.has_value())) {
    // 先唤醒协议等待者，再清空已兑现的承诺以免重复通知。
    out_exit_dispatching->set_value();
    out_exit_dispatching = std::nullopt;
    logger().info("{} do_out_dispatch: stop({}) at {}, set out_exit_dispatching",
                  conn, what, io_state);
  } else {
    if (unlikely(io_state != io_state_t::open)) {
      logger().info("{} do_out_dispatch: stop({}) at {}, no out_exit_dispatching",
                    conn, what, io_state);
    }
  }
}

// 未知状态无法安全决定写循环归属，终止以阻止继续调度。
void
IOHandler::shard_states_t::abort_wrong_io_state(SocketConnection &conn)
{
  logger().error("{} try_enter_out_dispatching() got wrong io_state {}",
                 conn, io_state);
  ceph_abort_msg("impossible");
}

// 等待读写两侧都不再访问装配器，区别于关闭整个后台任务门。
seastar::future<>
IOHandler::shard_states_t::wait_io_exit_dispatching()
{
  assert(seastar::this_shard_id() == sid);
  assert(io_state != io_state_t::open);
  assert(!gate.is_closed());
  // 同时取得两侧停止信号，任一侧仍在退出都不能归还装配器。
  return seastar::when_all(
    [this] {
      // 写循环若已进入延迟等待或早已空闲，此处无需再等。
      if (out_exit_dispatching) {
        return out_exit_dispatching->get_future();
      } else {
        return seastar::now();
      }
    }(),
    [this] {
      // 读循环仍在处理当前帧时等待其最终回调。
      if (in_exit_dispatching) {
        return in_exit_dispatching->get_future();
      } else {
        return seastar::now();
      }
    }()
  // 这里只需要两侧都已结束的信号，不向上返回结果元组。
  ).discard_result();
}

// 为目标分片创建独立上下文，并让旧上下文的循环观察到迁出。
IOHandler::shard_states_ref_t
IOHandler::shard_states_t::create_from_previous(
    shard_states_t &prv_states,
    seastar::shard_id new_sid)
{
  auto io_state = prv_states.io_state;
  // 活跃套接字必须先停用，不能把开放态直接复制到新分片。
  assert(io_state != io_state_t::open);
  // 只继承收发状态，任务门、等待信号和定时器都重新建立。
  auto ret = shard_states_t::create(new_sid, io_state);
  // 若原连接已停用，目标上下文不会接收任何后台任务。
  if (io_state == io_state_t::drop) {
    // the new gate should not never be used
    // 新门尚未接收工作，关闭结果必须立即就绪。
    auto fut = ret->gate.close();
    ceph_assert_always(fut.available());
  }
  // 唤醒旧分片等待状态变化的写循环，使其退出而非继续消费队列。
  prv_states.set_io_state(io_state_t::switched);
  return ret;
}

} // namespace crimson::net
