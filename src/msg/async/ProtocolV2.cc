// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <type_traits>

#include "ProtocolV2.h"
#include "AsyncMessenger.h"

#include "common/EventTrace.h"
#include "common/ceph_crypto.h"
#include "common/errno.h"
#include "include/random.h"
#include "auth/AuthClient.h"
#include "auth/AuthServer.h"
#include "auth/AuthSessionHandler.h" // for struct DecryptionError

#define dout_subsys ceph_subsys_ms
#undef dout_prefix
#define dout_prefix _conn_prefix(_dout)
std::ostream &ProtocolV2::_conn_prefix(std::ostream *_dout) {
  return *_dout << "--2- " << messenger->get_myaddrs() << " >> "
                << *connection->peer_addrs << " conn(" << connection << " "
                << this
		<< " " << ceph_con_mode_name(auth_meta->con_mode)
		<< " :" << connection->port
                << " s=" << get_state_name(state) << " pgs=" << peer_global_seq
                << " gs=" << global_seq << " cs=" << connect_seq
                << " l=" << connection->policy.lossy
                << " c_cookie=" << client_cookie
                << " s_cookie=" << server_cookie
                << " reconnecting=" << reconnecting
                << " rev1=" << HAVE_MSGR2_FEATURE(peer_supported_features,
                                                  REVISION_1)
                << " crypto rx=" << session_stream_handlers.rx.get()
                << " tx=" << session_stream_handlers.tx.get()
                << " comp rx=" << session_compression_handlers.rx.get()
                << " tx=" << session_compression_handlers.tx.get()
                << ").";
}

using namespace ceph::msgr::v2;

// 每一步返回下一个续体的地址，空指针结束本轮同步推进。
using CtPtr = Ct<ProtocolV2> *;
// 引用形式用于入口已经确定的步骤。
using CtRef = Ct<ProtocolV2> &;

// 异步移交或故障收尾后可能没有下一步。
void ProtocolV2::run_continuation(CtPtr pcontinuation) {
  // 仅对有效地址解引用，空值直接交还事件循环。
  if (pcontinuation) {
    run_continuation(*pcontinuation);
  }
}

// 在当前线程循环调用续体，集中处理解码、认证和解密异常。
void ProtocolV2::run_continuation(CtRef continuation) {
  try {
    // 每轮用上一步返回的续体继续，直到返回空指针。
    CONTINUATION_RUN(continuation)
  } catch (const ceph::buffer::error &e) {
    lderr(cct) << __func__ << " failed decoding of frame header: " << e.what()
               << dendl;
    // 解码失败后不能沿用当前帧位置。
    _fault();
  } catch (const ceph::crypto::onwire::MsgAuthError &e) {
    lderr(cct) << __func__ << " " << e.what() << dendl;
    // 消息认证失败时同样交给连接故障策略。
    _fault();
  } catch (const DecryptionError &) {
    // 此类解密异常在这里只记录并退出，未调用故障恢复。
    lderr(cct) << __func__ << " failed to decrypt frame payload" << dendl;
  }
}

// 控制帧写完后由指定的成员续体继续握手。
#define WRITE(B, D, C) write(D, CONTINUATION(C), B)

// 按本阶段所需字节数创建接收节点。
#define READ(L, C) read(CONTINUATION(C), ceph::buffer::ptr_node::create(ceph::buffer::create(L)))

// 已按段对齐分配的节点直接交给读路径。
#define READ_RXBUF(B, C) read(CONTINUATION(C), B)

#ifdef UNIT_TESTS_BUILT

#define INTERCEPT(S) { \
if(connection->interceptor) { \
  auto a = connection->interceptor->intercept(connection, (S)); \
  if (a == Interceptor::ACTION::FAIL) { \
    return _fault(); \
  } else if (a == Interceptor::ACTION::STOP) { \
    stop(); \
    connection->dispatch_queue->queue_reset(connection); \
    return nullptr; \
  }}}
  
#else
#define INTERCEPT(S)
#endif

// 初始化连接私有的协议状态，主动或被动角色由后续事件指定。
ProtocolV2::ProtocolV2(AsyncConnection *connection)
    : Protocol(2, connection),
      // 初始无会话，两个标识和收发相关轮次均从零开始。
      state(NONE),
      peer_supported_features(0),
      client_cookie(0),
      server_cookie(0),
      global_seq(0),
      connect_seq(0),
      peer_global_seq(0),
      message_seq(0),
      reconnecting(false),
      replacing(false),
      // 握手期间允许写控制帧，普通消息须等到就绪。
      can_write(false),
      bannerExchangeCallback(nullptr),
      // 收发组帧器引用同一组处理器，帧修订版要等版本交换后再确定。
      tx_frame_asm(&session_stream_handlers, false, cct->_conf->ms_crc_data,
                   &session_compression_handlers),
      rx_frame_asm(&session_stream_handlers, false, cct->_conf->ms_crc_data,
                   &session_compression_handlers),
      next_tag(static_cast<Tag>(0)),
      keepalive(false) {
}

// 连接停止时已显式清理事件和队列，析构体无需再驱动协议。
ProtocolV2::~ProtocolV2() {
}

// 主动建连从版本交换开始，重试时也要重新记录握手字节。
void ProtocolV2::connect() {
  ldout(cct, 1) << __func__ << dendl;
  state = START_CONNECT;
  pre_auth.enabled = true;
}

// 被动接入只设置入口，等读事件在所属线程启动握手。
void ProtocolV2::accept() {
  ldout(cct, 1) << __func__ << dendl;
  state = START_ACCEPT;
}

// 普通消息能否写出取决于协议就绪状态。
bool ProtocolV2::is_connected() { return can_write; }

// 请求优雅关闭，交给连接的写事件检查排空条件。
void ProtocolV2::shutdown() {
  // 已终止的连接无需再调度写事件。
  if (state == CLOSED) return;

  // 连接层已开始拒绝新提交，这里持写锁标记关闭，让最后一次确认能唤醒写事件。
  std::lock_guard<std::mutex> l(connection->write_lock);
  shutting_down = true;

  // Always defer to the write handler to teardown to avoid deadlocks!
  // 让 handle_write 检查待发消息、残留字节和待确认引用，三者皆空才正常关闭连接。
  connection->center->dispatch_event_external(connection->write_handler);
}

// 供持写锁的关闭路径单独检查未确认引用。
bool ProtocolV2::sent_queue_empty() const {
  /* must hold write_lock */
  return sent.empty();
}

/*
 * Tears down the message queues, and removes them from the
 * DispatchQueue Must hold write_lock prior to calling.
 */
// 放弃两个发送队列，不在这里撤销已交给分发层的消息。
void ProtocolV2::discard_out_queue() {
  ldout(cct, 10) << __func__ << " started" << dendl;

  for (auto& msg : sent) {
    ldout(cct, 20) << __func__ << " discard " << *msg << dendl;
  }
  // 释放可靠发送为重试保留的引用。
  sent.clear();
  for (auto& [ prio, entries ] : out_queue) {
    static_cast<void>(prio);
    for (auto& entry : entries) {
      ldout(cct, 20) << __func__ << " discard " << *entry.m << dendl;
    }
  }
  // 清空所有优先级的积压并允许以后重新调度写工作。
  out_queue.clear();
  write_in_progress = false;
}

// 完全重置会话时连同尚未分发和准备重发的旧消息一起丢弃。
void ProtocolV2::reset_session() {
  ldout(cct, 1) << __func__ << dendl;

  // 在同一次写锁保护下清队列并重置序号，防止新消息混入旧会话。
  std::lock_guard<std::mutex> l(connection->write_lock);
  if (connection->delay_state) {
    connection->delay_state->discard();
  }

  // 按连接编号撤销仍在分发队列排队的消息。
  connection->dispatch_queue->discard_queue(connection->conn_id);
  // 分别丢弃消息对象与已经组好的线上字节。
  discard_out_queue();
  connection->outgoing_bl.clear();

  // 排入远端重置通知，让上层感知原会话丢失。
  connection->dispatch_queue->queue_remote_reset(connection);

  // 双向序号与双方会话标识一起作废。
  out_seq = 0;
  in_seq = 0;
  client_cookie = 0;
  server_cookie = 0;
  // 清掉旧连接轮次和对端上次通告的接收进度。
  connect_seq = 0;
  peer_global_seq = 0;
  message_seq = 0;
  // 取消旧确认并等待新握手重新开放发送。
  ack_left = 0;
  can_write = false;
}

// 立即停止连接，清理未完成的收发工作。
void ProtocolV2::stop() {
  ldout(cct, 1) << __func__ << dendl;
  // 重复停止不再释放额度或注销套接字。
  if (state == CLOSED) {
    return;
  }

  if (connection->delay_state) connection->delay_state->flush();

  // 排除并发入队后再撤销回调和丢弃发送队列。
  std::lock_guard<std::mutex> l(connection->write_lock);

  // 先利用原状态判断哪些接收额度需要退还。
  reset_recv_state();
  discard_out_queue();

  // 由连接层注销连接并向事件中心投递清理任务。
  connection->_stop();

  // 同时关闭发送入口和协议事件入口。
  can_write = false;
  state = CLOSED;
}

// 连接层只报告错误，恢复策略由协议内部选择。
void ProtocolV2::fault() { _fault(); }

// 将可靠连接尚未确认的消息放回最高优先级队首。
void ProtocolV2::requeue_sent() {
  // 旧写事件不再负责驱动恢复后的队列。
  write_in_progress = false;
  // 没有待确认项时无需创建重发队列。
  if (sent.empty()) {
    return;
  }

  auto& rq = out_queue[CEPH_MSG_PRIO_HIGHEST];
  // 回退已分配的序号，重发时由写路径重新递增。
  out_seq -= sent.size();
  // 从尾部取出再插到队首，保留原发送顺序并排在新消息前。
  for (; !sent.empty(); sent.pop_back()) {
    auto& m = sent.back();
    ldout(cct, 5) << __func__ << " requeueing message m=" << m
                  << " seq=" << m->get_seq() << " type=" << m->get_type() << " "
                  << *m << dendl;
    // 清掉旧编码，恢复后按届时协商的特性准备载荷。
    m->clear_payload();
    rq.emplace_front(out_queue_entry_t{false, std::move(m)});
  }
}

// 依据对端的累计接收位置裁掉已送达的重发前缀。
uint64_t ProtocolV2::discard_requeued_up_to(uint64_t out_seq, uint64_t seq) {
  ldout(cct, 10) << __func__ << " " << seq << dendl;
  // 持写锁检查最高优先级队列，避免与入队及取队首交错。
  std::lock_guard<std::mutex> l(connection->write_lock);
  const auto it = out_queue.find(CEPH_MSG_PRIO_HIGHEST);
  // 没有该队列时直接以对端通告值为后续编号基数。
  if (it == out_queue.end()) {
    return seq;
  }
  auto& rq = it->second;
  // 有队列时从回退后的本地序号起算。
  uint64_t count = out_seq;
  // 每次只检查队首，循环更新表达式负责弹出已确认项。
  for (; !rq.empty(); rq.pop_front()) {
    auto& m = rq.front().m;
    // 零序号表示尚未编号，超过确认位置的旧消息也必须保留。
    if (m->get_seq() == 0 || m->get_seq() > seq) {
      break;
    }
    ldout(cct, 5) << __func__ << " discarding message m=" << m
                  << " seq=" << m->get_seq() << " ack_seq=" << seq << " "
                  << *m << dendl;
    // 每移除一条就补回一个此前回退的序号。
    count++;
  }
  // 删除空桶，保证取队首时首个优先级总有消息。
  if (rq.empty()) out_queue.erase(it);
  return count;
}

// 让下次认证从新的元数据和空白握手记录开始。
void ProtocolV2::reset_security() {
  ldout(cct, 5) << __func__ << dendl;

  // 更换元数据对象，旧引用仍可供锁外认证调用持有。
  auth_meta.reset(new AuthConnectionMeta);
  // 双向流状态与本次连接绑定，不能沿用到下一次握手。
  session_stream_handlers.rx.reset(nullptr);
  session_stream_handlers.tx.reset(nullptr);
  // 旧收发记录都不能参与下次签名。
  pre_auth.rxbuf.clear();
  pre_auth.txbuf.clear();
}

// it's expected the `write_lock` is held while calling this method.
// 在持写锁的清理路径撤销当前帧及其尚未完成的读写操作。
void ProtocolV2::reset_recv_state() {
  ldout(cct, 5) << __func__ << dendl;

  // 写线程编码时会释放写锁，跨线程销毁处理器须转交其事件中心。
  if (!connection->center->in_thread()) {
    // execute in the same thread that uses the rx/tx handlers. We need
    // to do the warp because holding `write_lock` is not enough as
    // `write_event()` unlocks it just before calling `write_message()`.
    // `submit_to()` here is NOT blocking.
    // 任务只捕获 this，提交方不等待清理完成，也没有在此增加连接引用。
    connection->center->submit_to(connection->center->get_id(), [this] {
      // Possibly unnecessary. See the comment in `deactivate_existing`.
      // 回到所属线程后按连接锁、写锁的顺序保护状态和收发资源。
      std::lock_guard<std::mutex> l(connection->lock);
      std::lock_guard<std::mutex> wl(connection->write_lock);
      ldout(cct, 5) << "reset_recv_state (warped) reseting crypto and compression handlers"
                    << dendl;
      // 同时撤销旧认证和压缩状态。
      reset_security();
      reset_compression();
    }, /* always_async = */true);
  } else {
    // 已在所属线程时可直接重置两组处理器。
    reset_security();
    reset_compression();
  }

  // clean read and write callbacks
  // 清掉续读标记使 process 不再调用旧读回调，并撤销待执行的写回调。
  connection->pendingReadLen.reset();
  connection->writeCallback = {};

  // 使旧标签失效，保留阶段值供额度回退判断。
  next_tag = static_cast<Tag>(0);

  reset_throttle();
}

// 按帧描述中的逻辑长度计算本条消息的限流字节数。
size_t ProtocolV2::get_current_msg_size() const {
  // 计算前必须已有包含首段的有效前导。
  ceph_assert(rx_frame_asm.get_num_segments() > 0);
  size_t sum = 0;
  // we don't include SegmentIndex::Msg::HEADER.
  // 跳过下标零的消息头，其余段即便尚未读取也已有长度。
  for (size_t i = 1; i < rx_frame_asm.get_num_segments(); i++) {
    sum += rx_frame_asm.get_segment_logical_len(i);
  }
  return sum;
}

// 根据停下来的步骤反推已申请成功且仍由协议持有的额度。
void ProtocolV2::reset_throttle() {
  // 只有越过消息数检查且尚未移交给消息对象时才退一个名额。
  if (state > THROTTLE_MESSAGE && state <= THROTTLE_DONE &&
      connection->policy.throttler_messages) {
    ldout(cct, 10) << __func__ << " releasing " << 1
                   << " message to policy throttler "
                   << connection->policy.throttler_messages->get_current()
                   << "/" << connection->policy.throttler_messages->get_max()
                   << dendl;
    connection->policy.throttler_messages->put();
  }
  // 等待字节额度时尚未取得它，必须严格越过该状态才退还。
  if (state > THROTTLE_BYTES && state <= THROTTLE_DONE) {
    // 没有配置字节限流器时即使越过该阶段也没有额度可退。
    if (connection->policy.throttler_bytes) {
      // 用与申请时一致的逻辑长度归还字节额度。
      const size_t cur_msg_size = get_current_msg_size();
      ldout(cct, 10) << __func__ << " releasing " << cur_msg_size
                     << " bytes to policy throttler "
                     << connection->policy.throttler_bytes->get_current() << "/"
                     << connection->policy.throttler_bytes->get_max() << dendl;
      connection->policy.throttler_bytes->put(cur_msg_size);
    }
  }
  // 分发额度最后取得，仅全部通过后才由此路径归还。
  if (state > THROTTLE_DISPATCH_QUEUE && state <= THROTTLE_DONE) {
    const size_t cur_msg_size = get_current_msg_size();
    ldout(cct, 10)
        << __func__ << " releasing " << cur_msg_size
        << " bytes to dispatch_queue throttler "
        << connection->dispatch_queue->dispatch_throttler.get_current() << "/"
        << connection->dispatch_queue->dispatch_throttler.get_max() << dendl;
    // 分发队列的限额与连接策略的字节限额分别记账。
    connection->dispatch_queue->dispatch_throttle_release(cur_msg_size);
  }
}

// 根据故障阶段、可靠性和积压情况决定是否保留会话。
CtPtr ProtocolV2::_fault() {
  ldout(cct, 10) << __func__ << dendl;

  // 终止或尚未激活的对象不能再次启动恢复。
  if (state == CLOSED || state == NONE) {
    ldout(cct, 10) << __func__ << " connection is already closed" << dendl;
    return nullptr;
  }

  // 有损连接仅在主动握手区间保留重试机会。
  if (connection->policy.lossy &&
      !(state >= START_CONNECT && state <= SESSION_RECONNECTING)) {
    ldout(cct, 2) << __func__ << " on lossy channel, failing" << dendl;
    // 其余有损故障直接停止并向分发层报告本地重置。
    stop();
    connection->dispatch_queue->queue_reset(connection);
    return nullptr;
  }

  // 关掉写入口和回队必须与并发发送共用写锁。
  connection->write_lock.lock();

  can_write = false;
  // requeue sent items
  // 先恢复未确认消息，再判断是否确实无事可做。
  requeue_sent();

  // 关闭期间或无积压且未接管旧连接的被动握手失败时直接结束。
  if (shutting_down || (out_queue.empty() && state >= START_ACCEPT &&
      state <= SESSION_ACCEPTING && !replacing)) {
    ldout(cct, 2) << __func__ << " shutting down or with nothing to send and in the half "
                   << "accept state just closed" << dendl;
    // stop 会再次取写锁，调用前必须释放。
    connection->write_lock.unlock();
    stop();
    connection->dispatch_queue->queue_reset(connection);
    return nullptr;
  }

  // 撤销可能在途的替换标记，再清理故障套接字和未完成帧。
  replacing = false;
  connection->fault();
  reset_recv_state();

  // 后续握手重新判断是否能恢复会话。
  reconnecting = false;

  // 允许待命、没有消息或保活需求时可休眠，竞争让步另走退避。
  if (connection->policy.standby && out_queue.empty() && !keepalive &&
      state != WAIT) {
    ldout(cct, 1) << __func__ << " with nothing to send, going to standby"
                  << dendl;
    state = STANDBY;
    // 释放写锁后等待下一次提交，当前读事件不安排重试。
    connection->write_lock.unlock();
    return nullptr;
  }
  // 纯服务端即使有积压也要等对端主动接回。
  if (connection->policy.server) {
    ldout(cct, 1) << __func__ << " server, going to standby, even though i have stuff queued" << dendl;
    state = STANDBY;
    // 服务端保留队列并释放写锁，等待新的接入请求。
    connection->write_lock.unlock();
    return nullptr;
  }

  // 退出队列临界区，再安排下一次连接事件。
  connection->write_lock.unlock();

  // 主动握手、收到 WAIT 或接入侧会话协商失败时退避，其余走立即重连分支。
  if (!(state >= START_CONNECT && state <= SESSION_RECONNECTING) &&
      state != WAIT &&
      state != SESSION_ACCEPTING /* due to connection race */) {
    // policy maybe empty when state is in accept
    // 在准备主动重连前再次检查服务端策略，服务端分支只切回待命。
    if (connection->policy.server) {
      ldout(cct, 1) << __func__ << " server, going to standby" << dendl;
      state = STANDBY;
    } else {
      ldout(cct, 1) << __func__ << " initiating reconnect" << dendl;
      // 推进会话轮次，并为新尝试取得全局序号。
      connect_seq++;
      global_seq = messenger->get_global_seq();
      // 重设协议和底层连接两个入口，重新记录握手。
      state = START_CONNECT;
      pre_auth.enabled = true;
      connection->state = AsyncConnection::STATE_CONNECTING;
    }
    // 清空旧延迟并直接唤醒读事件启动连接。
    backoff = utime_t();
    connection->center->dispatch_event_external(connection->read_handler);
  } else {
    // 对端要求等待时直接使用最大退避时间。
    if (state == WAIT) {
      backoff.set_from_double(cct->_conf->ms_max_backoff);
    } else if (backoff == utime_t()) {
      // 首次失败从配置的初始秒数起步。
      backoff.set_from_double(cct->_conf->ms_initial_backoff);
    } else {
      // 后续延迟翻倍，超过配置上限时截断。
      backoff += backoff;
      if (backoff > cct->_conf->ms_max_backoff)
        backoff.set_from_double(cct->_conf->ms_max_backoff);
    }

    // 已有服务端标识才递增恢复轮次，新建会话仍以零开始。
    if (server_cookie) {
      connect_seq++;
    }

    // 刷新全局序号并将两个状态机切回主动连接入口。
    global_seq = messenger->get_global_seq();
    state = START_CONNECT;
    pre_auth.enabled = true;
    connection->state = AsyncConnection::STATE_CONNECTING;
    ldout(cct, 1) << __func__ << " waiting " << backoff << dendl;
    // woke up again;
    // 保存唤醒事件编号，纳秒除以一千换成事件中心使用的微秒。
    connection->register_time_events.insert(
        connection->center->create_time_event(backoff.to_nsec() / 1000,
                                              connection->wakeup_handler));
  }
  // 恢复由后续事件接手，旧续体链到此结束。
  return nullptr;
}

// 按本轮连接特性编码消息，帧级保护由后续组帧器负责。
void ProtocolV2::prepare_send_message(uint64_t features, const MessageRef& m) {
  ldout(cct, 20) << __func__ << " m=" << *m << dendl;

  // associate message with Connection (for benefit of encode_payload)
  ldout(cct, 20) << __func__ << (m->empty_payload() ? " encoding features " : " half-reencoding features ")
		 << features << " " << m  << " " << *m << dendl;

  // encode and copy out of *m
  m->encode(features, 0);
}

// 接管上层提交的消息，允许在握手完成前先排队。
void ProtocolV2::send_message(MessageRef&& m) {
  // 锁外取特性快照，稍后入队时还要验证。
  uint64_t f = connection->get_features();

  // TODO: Currently not all messages supports reencode like MOSDMap, so here
  // only let fast dispatch support messages prepare message
  // 借用快速分发判定选择可在提交线程提前编码的消息。
  const bool can_fast_prepare = messenger->ms_can_fast_dispatch(*m);
  bool is_prepared;
  // 特性尚未确定时把编码留给写线程。
  if (can_fast_prepare && f) {
    prepare_send_message(f, m);
    is_prepared = can_fast_prepare;
  } else {
    is_prepared = false;
  }

  // 写锁把特性复查、队列插入和唤醒决策连在一起。
  std::lock_guard<std::mutex> l(connection->write_lock);
  // "features" changes will change the payload encoding
  // 若编码期间连接失去就绪状态或特性改变，旧载荷不能复用。
  if (can_fast_prepare && (!can_write || connection->get_features() != f)) {
    // ensure the correctness of message encoding
    // 清空载荷并标记出队后需要再编码。
    m->clear_payload();
    is_prepared = false;
    ldout(cct, 10) << __func__ << " clear encoded buffer previous " << f
                   << " != " << connection->get_features() << dendl;
  }
  // 已关闭时不移走调用方的引用，外层 send_msg 仍会返回零。
  if (state == CLOSED) {
    ldout(cct, 10) << __func__ << " connection closed."
                   << " Drop message " << *m << dendl;
  } else {
    ldout(cct, 5) << __func__ << " enqueueing message m=" << *m << dendl;
    m->queue_start = ceph::mono_clock::now();
    m->trace.event("async enqueueing message");
    // 按消息优先级选择队列，同级新消息从尾部进入。
    auto& oq = out_queue[m->get_priority()];
    oq.emplace_back(out_queue_entry_t{is_prepared, std::move(m)});
    // 正常可写或需要唤醒待命连接时才调度，已有写工作则合并。
    if (((!replacing && can_write) || state == STANDBY) && !write_in_progress) {
      // 先登记写工作，再通知事件线程，避免另一提交者重复调度。
      write_in_progress = true;
      connection->center->dispatch_event_external(connection->write_handler);
    }
  }
}

// 登记待发保活，由写线程统一组帧。
void ProtocolV2::send_keepalive() {
  ldout(cct, 10) << __func__ << dendl;
  // 与写线程消费保活标志使用同一把锁。
  std::lock_guard<std::mutex> l(connection->write_lock);
  // 已关闭的协议不再发起探测。
  if (state != CLOSED) {
    keepalive = true;
    connection->center->dispatch_event_external(connection->write_handler);
  }
}

// 连接没有待续读操作时，按协议停留的位置恢复执行。
void ProtocolV2::read_event() {
  ldout(cct, 20) << __func__ << dendl;

  switch (state) {
    // 主动侧先启动版本交换并取得全局序号。
    case START_CONNECT:
      run_continuation(CONTINUATION(start_client_banner_exchange));
      break;
    // 被动侧使用自己的问候完成回调。
    case START_ACCEPT:
      run_continuation(CONTINUATION(start_server_banner_exchange));
      break;
    // 就绪时从新帧前导开始读。
    case READY:
      run_continuation(CONTINUATION(read_frame));
      break;
    // 额度不足后的唤醒从原步骤继续，避免重复扣减已取得的额度。
    case THROTTLE_MESSAGE:
      run_continuation(CONTINUATION(throttle_message));
      break;
    case THROTTLE_BYTES:
      run_continuation(CONTINUATION(throttle_bytes));
      break;
    case THROTTLE_DISPATCH_QUEUE:
      run_continuation(CONTINUATION(throttle_dispatch_queue));
      break;
    // 其余握手步骤由读写回调接续，此处不另起一条链。
    default:
      break;
  }
}

// 从按优先级降序排列的队列中取出最先应发送的一项。
ProtocolV2::out_queue_entry_t ProtocolV2::_get_next_outgoing() {
  // 队列为空时保留默认空引用，通知写循环停止取消息。
  out_queue_entry_t out_entry;

  // 降序映射的首个桶对应目前最高的发送优先级。
  if (const auto it = out_queue.begin(); it != out_queue.end()) {
    auto& entries = it->second;
    // 空桶在上次取完时应已删除。
    ceph_assert(!entries.empty());
    // 先保留消息引用再移除队首。
    out_entry = entries.front();
    entries.pop_front();
    // 最后一项取走后删除该优先级，露出下一个非空队列。
    if (entries.empty()) {
      out_queue.erase(it);
    }
  }
  return out_entry;
}

// 在事件线程为消息编号、捎带确认并尝试发送完整帧。
ssize_t ProtocolV2::write_message(const MessageRef& m, bool more) {
  FUNCTRACE(cct);
  // 组帧器和待写字节由所属事件线程操作。
  ceph_assert(connection->center->in_thread());
  // 直到实际组帧才分配序号，因而编号反映出队次序。
  m->set_seq(++out_seq);

  // 在连接锁内一起取接收进度和清待确认计数，避免漏掉新到消息。
  connection->lock.lock();
  uint64_t ack_seq = in_seq;
  ack_left = 0;
  // 取完快照立即释放连接锁，后面的组帧和套接字写入由事件线程执行。
  connection->lock.unlock();

  ceph_msg_header &header = m->get_header();
  ceph_msg_footer &footer = m->get_footer();

  // 将消息自身的发送序号与反方向的累计确认分别写入二版头。
  ceph_msg_header2 header2{header.seq,        header.tid,
                           header.type,       header.priority,
                           header.version,
                           ceph_le32(0),      header.data_off,
                           ceph_le64(ack_seq),
                           footer.flags,      header.compat_version,
                           header.reserved};

  // 消息头、前段、中段和数据段分别交给帧编码器。
  auto message = MessageFrame::Encode(
			     header2,
			     m->get_payload(),
			     m->get_middle(),
			     m->get_data());
  // 组帧失败时显式减一次引用计数并返回错误，调用方的 MessageRef 仍在作用域内。
  if (!append_frame(message)) {
    m->put();
    return -EILSEQ;
  }

  ldout(cct, 2) << __func__ << " sending message m=" << m
                << " seq=" << m->get_seq() << " " << *m << dendl;

  m->trace.event("async writing message");
  ldout(cct, 20) << __func__ << " sending m=" << m << " seq=" << m->get_seq()
                 << " src=" << entity_name_t(messenger->get_myname())
                 << " off=" << header2.data_off
                 << dendl;
  // 记录尝试前的总积压字节数，便于按剩余长度计算本轮写出量。
  ssize_t total_send_size = connection->outgoing_bl.length();
  // more 提示后面还有消息，返回值表示剩余字节数或负错误码。
  ssize_t rc = connection->_try_send(more);
  if (rc < 0) {
    ldout(cct, 1) << __func__ << " error sending " << m << ", "
                  << cpp_strerror(rc) << dendl;
  } else {
    const auto sent_bytes = total_send_size - connection->outgoing_bl.length();
    connection->logger->inc(l_msgr_send_bytes, sent_bytes);
    if (session_stream_handlers.tx) {
      connection->logger->inc(l_msgr_send_encrypted_bytes, sent_bytes);
    }
    ldout(cct, 10) << __func__ << " sending " << m
                   << (rc ? " continuely." : " done.") << dendl;
  }

#if defined(WITH_EVENTTRACE)
  if (m->get_type() == CEPH_MSG_OSD_OP)
    OID_EVENT_TRACE_WITH_MSG(m, "SEND_MSG_OSD_OP_END", false);
  else if (m->get_type() == CEPH_MSG_OSD_OPREPLY)
    OID_EVENT_TRACE_WITH_MSG(m, "SEND_MSG_OSD_OPREPLY_END", false);
#endif

  // 写缓冲清空也只说明本地写出完成，可靠消息仍须等对端确认。
  return rc;
}

// 先在临时缓冲中生成帧，成功后才并入连接待写字节。
template <class F>
bool ProtocolV2::append_frame(F& frame) {
  ceph::bufferlist bl;
  try {
    // 发送处理器报错时向调用者返回失败，由外层决定如何收尾。
    bl = frame.get_buffer(tx_frame_asm);
  } catch (ceph::crypto::onwire::TxHandlerError &e) {
    ldout(cct, 1) << __func__ << " " << e.what() << dendl;
    return false;
  }

  ldout(cct, 25) << __func__ << " assembled frame " << bl.length()
                 << " bytes " << tx_frame_asm << dendl;
  // 转移编码结果的缓冲所有权，此处尚未调用套接字发送。
  connection->outgoing_bl.claim_append(bl);
  return true;
}

// 用对端的累计确认回收可靠发送队列中的消息引用。
void ProtocolV2::handle_message_ack(uint64_t seq) {
  // 有损策略不保存待确认副本。
  if (connection->policy.lossy) {  // lossy connections don't keep sent messages
    return;
  }

  ldout(cct, 15) << __func__ << " seq=" << seq << dendl;

  // trim sent list
  // 每次最多回收一百二十八条，限制持写锁遍历的工作量。
  static const int max_pending = 128;
  int i = 0;
  // 临时数组把引用保留到解锁后再释放。
  std::array<MessageRef, max_pending> pending;
  auto now = ceph::mono_clock::now();
  // 与写线程加入待确认队列及故障回队互斥。
  connection->write_lock.lock();
  // 只弹出已覆盖的队首前缀，达到批次上限后余项留待后续处理。
  while (!sent.empty() && sent.front()->get_seq() <= seq && i < max_pending) {
    auto& m = pending[i++] = std::move(sent.front());
    sent.pop_front();
    ldout(cct, 10) << __func__ << " got ack seq " << seq
                   << " >= " << m->get_seq() << " on " << m << " " << *m
                   << dendl;
  }
  // 只要移除了队首就刷新时间，同一确认序号也可能继续清理上批剩下的消息。
  if (i > 0) {
    last_ack_progress = ceph::coarse_mono_clock::now();
  }

  // 关闭期间只要 sent 已空就唤醒写事件，哪怕本次没有移除消息。
  if (unlikely(shutting_down) && sent_queue_empty()) {
    connection->center->dispatch_event_external(connection->write_handler);
  }

  // 先解锁再让临时数组析构，避免消息释放工作占用写锁。
  connection->write_lock.unlock();
  connection->logger->tinc(l_msgr_handle_ack_lat, ceph::mono_clock::now() - now);
}

// 撤销旧压缩协商结果及两个方向的处理器。
void ProtocolV2::reset_compression() {
  ldout(cct, 5) << __func__ << dendl;

  comp_meta = CompConnectionMeta{};
  session_compression_handlers.rx.reset(nullptr);
  session_compression_handlers.tx.reset(nullptr);
}

// 在连接所属事件线程推进保活、消息、确认和握手残留字节。
void ProtocolV2::write_event() {
  ldout(cct, 10) << __func__ << dendl;
  ssize_t r = 0;

  // 持写锁选择工作，取走消息后会暂时解锁执行编码。
  connection->write_lock.lock();
  // 普通消息只在握手允许写入后参加调度。
  if (can_write) {
    // 待发保活先追加到连接缓冲，由下面的写循环排出。
    if (keepalive) {
      ldout(cct, 10) << __func__ << " appending keepalive" << dendl;
      auto keepalive_frame = KeepAliveFrame::Encode();
      // 组帧失败时先释放写锁，再持连接锁进入故障处理。
      if (!append_frame(keepalive_frame)) {
        connection->write_lock.unlock();
        connection->lock.lock();
        fault();
        connection->lock.unlock();
        return;
      }
      // 成功追加后消费请求，无需等待保活回复。
      keepalive = false;
    }

    auto start = ceph::mono_clock::now();
    bool more;
    // 每轮先排上次未写完的字节，再选择一条新消息。
    do {
      // 这里检查的是连接的字节缓冲，待发消息队列另行取出。
      if (connection->is_queued()) {
	// 正值表示仍有积压，负值表示失败，两者都暂停取新消息。
	if (r = connection->_try_send(); r!= 0) {
	  // either fails to send or not all queued buffer is sent
	  break;
	}
      }

      // 队列已经排空时跳到独立确认检查。
      auto out_entry = _get_next_outgoing();
      if (!out_entry.m) {
        break;
      }

      // 可靠连接在解锁前就保留引用，进入 sent 时消息可能尚未编号或写出。
      if (!connection->policy.lossy) {
        // put on sent list
        // 从第一条未确认消息出现时开始计停滞时长。
        if (sent.empty()) {
          last_ack_progress = ceph::coarse_mono_clock::now();
        }
        sent.push_back(out_entry.m);
      }
      // 取当前积压情况作为连续发送提示，随后允许提交线程入队。
      more = !out_queue.empty();
      connection->write_lock.unlock();

      // send_message or requeue messages may not encode message
      // 尚未准备或重发的消息使用当前特性编码。
      if (!out_entry.is_prepared) {
        prepare_send_message(connection->get_features(), out_entry.m);
      }

      if (out_entry.m->queue_start != ceph::mono_time()) {
        connection->logger->tinc(l_msgr_send_messages_queue_lat,
				 ceph::mono_clock::now() -
				 out_entry.m->queue_start);
      }

      // 组帧并尝试写出，返回值决定能否继续出队。
      r = write_message(out_entry.m, more);

      // 重新持锁后才能检查是否仍可写并取下一项。
      connection->write_lock.lock();
      // 返回零时本次缓冲已经排空，循环尾部再检查是否仍可写。
      if (r == 0) {
        ;
      } else if (r < 0) {
        ldout(cct, 1) << __func__ << " send msg failed" << dendl;
        // 负值留到释放写锁后统一报故障。
        break;
      } else if (r > 0) {
	// Outbound message in-progress, thread will be re-awoken
	// when the outbound socket is writeable again
        // 字节未发完时由套接字可写事件接续。
        break;
      }
    } while (can_write);
    // 结束本轮写调度，允许新入队消息再次唤醒。
    write_in_progress = false;

    // if r > 0 mean data still lefted, so no need _try_send.
    // 没有写错误或残留阻塞时才尝试补发独立确认。
    if (r == 0) {
      // 快照记录本次准备抵消的确认数量。
      uint64_t left = ack_left;
      // 没有可捎带的出站数据且仍欠确认时，单独发送累计确认。
      if (left) {
        ldout(cct, 10) << __func__ << " try send msg ack, acked " << left
                       << " messages" << dendl;
        // 帧里写最高接收序号，不能把待确认条数当序号。
        auto ack_frame = AckFrame::Encode(in_seq);
        // 确认帧成功进入待写缓冲后才允许扣减计数。
        if (append_frame(ack_frame)) {
          // 只扣除快照中的数量，保留随后新增的确认需求。
          ack_left -= left;
          left = ack_left;
          // 用是否还有确认要发作为继续写入提示。
          r = connection->_try_send(left);
        } else {
          // 将组帧错误转成与消息发送相同的失败返回值。
          r = -EILSEQ;
        }
      } else if (is_queued()) {
        // 没有独立确认时仍可能有控制帧字节待写。
        r = connection->_try_send();
      }
    }
    // 释放写锁后才可在错误路径获取连接锁。
    connection->write_lock.unlock();

    connection->logger->tinc(l_msgr_running_send_time,
                             ceph::mono_clock::now() - start);
    // 部分写入等待下次可写事件，只有负值进入故障路径。
    if (r < 0) {
      ldout(cct, 1) << __func__ << " send msg failed" << dendl;
      // 先前已释放写锁，此处可按正常锁序处理连接故障。
      connection->lock.lock();
      fault();
      connection->lock.unlock();
      return;
    }
  } else {
    // 普通消息尚不可写时，撤销本次调度标志并按连接锁在前的顺序重取锁。
    write_in_progress = false;
    connection->write_lock.unlock();
    connection->lock.lock();
    connection->write_lock.lock();
    // 只有非服务端才从待命主动重连，单独的保活标志不计入 is_queued()。
    if (state == STANDBY && !connection->policy.server && is_queued()) {
      ldout(cct, 10) << __func__ << " policy.server is false" << dendl;
      // 仅恢复已有会话时增加轮次。
      if (server_cookie) {  // only increment connect_seq if there is a session
        connect_seq++;
      }
      // 交给连接层重启套接字连接及协议握手。
      connection->_connect();
    } else if (connection->cs && state != NONE && state != CLOSED &&
               state != START_CONNECT) {
      // 其他可用套接字仍可写出握手残留，避开迁移、关闭和初始连接阶段。
      r = connection->_try_send();
      // 写握手数据失败时保留连接锁并先放开写锁。
      if (r < 0) {
        ldout(cct, 1) << __func__ << " send outcoming bl failed" << dendl;
        connection->write_lock.unlock();
        fault();
        connection->lock.unlock();
        return;
      }
    }
    // 结束待命或握手写入检查，按取锁的相反顺序退出。
    connection->write_lock.unlock();
    connection->lock.unlock();
  }
}

// 以待确认队列上一次实际进展衡量停滞时间。
bool ProtocolV2::is_stalled(ceph::coarse_mono_time now,
                            ceph::timespan limit) {
  // 同时读取队列和它的单调时间基准，避免跨越一次清空再入队。
  std::lock_guard l(connection->write_lock);
  return !sent.empty() && now - last_ack_progress > limit;
}

// 供持写锁的调用方检查待发消息或尚未排尽的线上字节。
bool ProtocolV2::is_queued() {
  /* must hold write_lock */
  return !out_queue.empty() || connection->is_queued();
}

void ProtocolV2::dump(Formatter *f) {
  f->open_object_section("v2");
  f->dump_string("state", get_state_name(state));
  if (auth_meta) {
    f->dump_string("con_mode", ceph_con_mode_name(auth_meta->con_mode));
  }
  f->dump_bool("rev1", HAVE_MSGR2_FEATURE(peer_supported_features, REVISION_1));
  f->dump_unsigned("connect_seq", connect_seq);
  f->dump_unsigned("peer_global_seq", peer_global_seq);

  f->open_object_section("crypto");
  f->dump_string(
      "rx", session_stream_handlers.rx
                ? session_stream_handlers.rx->cipher_name()
                : "PLAIN");
  f->dump_string(
      "tx", session_stream_handlers.tx
                ? session_stream_handlers.tx->cipher_name()
                : "PLAIN");
  f->close_section();  // crypto

  f->open_object_section("compression");
  f->dump_string(
      "rx", session_compression_handlers.rx
                ? session_compression_handlers.rx->compressor_name()
                : "UNCOMPRESSED");
  f->dump_string(
      "tx", session_compression_handlers.tx
                ? session_compression_handlers.tx->compressor_name()
                : "UNCOMPRESSED");
  f->close_section();  // compression
  f->close_section();  // v2
}

// 把定长读取的同步返回和异步回调汇入同一个带缓冲的续体。
CtPtr ProtocolV2::read(CONTINUATION_RXBPTR_TYPE<ProtocolV2> &next,
                       rx_buffer_t &&buffer) {
  // 移交节点前先取字节数和数据地址。
  const auto len = buffer->length();
  const auto buf = buffer->c_str();
  // 续体持有节点，连接层跨多次可读事件仍向同一地址填充。
  next.node = std::move(buffer);
  // 未读满时连接保存回调，读满或失败时再进入下面的函数。
  ssize_t r = connection->read(len, buf,
    [&next, this](char *buffer, int r) {
      // 仅将完整读到的握手字节计入签名材料。
      if (unlikely(pre_auth.enabled) && r >= 0) {
        pre_auth.rxbuf.append(*next.node);
	ceph_assert(!cct->_conf->ms_die_on_bug ||
		    pre_auth.rxbuf.length() < 20000000);
      }
      // 先保存结果码再恢复执行，让下一步区分成功和失败。
      next.r = r;
      run_continuation(next);
    });
  // 零表示已同步读满，负值也要交给对应步骤处理。
  if (r <= 0) {
    // error or done synchronously
    // 同步完成不会再收到回调，需要在此补记握手数据。
    if (unlikely(pre_auth.enabled) && r == 0) {
      pre_auth.rxbuf.append(*next.node);
      ceph_assert(!cct->_conf->ms_die_on_bug ||
		  pre_auth.rxbuf.length() < 20000000);
    }
    next.r = r;
    return &next;
  }

  // 正值是剩余字节数，暂停当前链以免重复读取。
  return nullptr;
}

// 将控制帧编码成线上字节后复用握手写路径。
template <class F>
CtPtr ProtocolV2::write(std::string_view desc,
                        CONTINUATION_TYPE<ProtocolV2> &next,
                        F &frame) {
  ceph::bufferlist bl;
  try {
    // 按当前修订版及已安装的流处理器组帧。
    bl = frame.get_buffer(tx_frame_asm);
  } catch (ceph::crypto::onwire::TxHandlerError &e) {
    ldout(cct, 1) << __func__ << " " << e.what() << dendl;
    // 发送处理器失败时不能进入预定的成功步骤。
    return _fault();
  }

  ldout(cct, 25) << __func__ << " assembled frame " << bl.length()
                 << " bytes " << tx_frame_asm << dendl;
  return write(desc, next, bl);
}

// 写出握手数据，依据剩余字节决定立即继续还是等待回调。
CtPtr ProtocolV2::write(std::string_view desc,
                        CONTINUATION_TYPE<ProtocolV2> &next,
                        ceph::bufferlist &buffer) {
  // 在连接接管缓冲前保留一份发送记录，供核对对端签名。
  if (unlikely(pre_auth.enabled)) {
    pre_auth.txbuf.append(buffer);
    ceph_assert(!cct->_conf->ms_die_on_bug ||
		pre_auth.txbuf.length() < 20000000);
  }

  // 连接会先尝试发送，只有仍有字节待写才保存回调。
  ssize_t r =
      connection->write(buffer, [&next, desc, this](int r) {
        // 当前 handle_write_callback 只传零，若传负值则报故障后仍会执行下方续体。
        if (r < 0) {
          ldout(cct, 1) << __func__ << " " << desc << " write failed r=" << r
                        << " (" << cpp_strerror(r) << ")" << dendl;
          connection->inject_delay();
          _fault();
        }
        // 连接层持连接锁取走回调，释放写锁后才恢复握手。
        run_continuation(next);
      });

  // 同步失败直接终止当前尝试。
  if (r < 0) {
    ldout(cct, 1) << __func__ << " " << desc << " write failed r=" << r
                  << " (" << cpp_strerror(r) << ")" << dendl;
    return _fault();
  } else if (r == 0) {
    // 同步写完时立即返回下一步，无需另排事件。
    next.setParams();
    return &next;
  }

  // 缓冲尚未排空，等待连接层的写完成通知。
  return nullptr;
}

// 双方先交换帧协议能力，问候完成后才回到各自的认证入口。
CtPtr ProtocolV2::_banner_exchange(CtRef callback) {
  ldout(cct, 20) << __func__ << dendl;
  // 保存成员续体地址，跨越后续多次异步读写。
  bannerExchangeCallback = &callback;

  ceph::bufferlist banner_payload;
  using ceph::encode;
  // 依次通告本端支持的能力和要求对端具备的能力。
  encode((uint64_t)CEPH_MSGR2_SUPPORTED_FEATURES, banner_payload, 0);
  encode((uint64_t)CEPH_MSGR2_REQUIRED_FEATURES, banner_payload, 0);

  ceph::bufferlist bl;
  // 固定前缀后跟十六位载荷字节数，再拼接两组能力位。
  bl.append(CEPH_BANNER_V2_PREFIX, strlen(CEPH_BANNER_V2_PREFIX));
  encode((uint16_t)banner_payload.length(), bl, 0);
  bl.claim_append(banner_payload);

  INTERCEPT(state == BANNER_CONNECTING ? 3 : 4);

  // 自己的版本声明写完后再读取对端声明。
  return WRITE(bl, "banner", _wait_for_peer_banner);
}

// 先读固定前缀和两字节长度，避免假定对端载荷大小。
CtPtr ProtocolV2::_wait_for_peer_banner() {
  unsigned banner_len = strlen(CEPH_BANNER_V2_PREFIX) + sizeof(ceph_le16);
  return READ(banner_len, _handle_peer_banner);
}

// 核实二版协议前缀并解析后续声明长度。
CtPtr ProtocolV2::_handle_peer_banner(rx_buffer_t &&buffer, int r) {
  ldout(cct, 20) << __func__ << " r=" << r << dendl;

  // 读取失败时不能继续访问前缀缓冲。
  if (r < 0) {
    ldout(cct, 1) << __func__ << " read peer banner failed r=" << r << " ("
                  << cpp_strerror(r) << ")" << dendl;
    return _fault();
  }

  unsigned banner_prefix_len = strlen(CEPH_BANNER_V2_PREFIX);

  // 前缀不符时单独识别旧版协议，本连接不会就地降级。
  if (memcmp(buffer->c_str(), CEPH_BANNER_V2_PREFIX, banner_prefix_len)) {
    if (memcmp(buffer->c_str(), CEPH_BANNER, strlen(CEPH_BANNER)) == 0) {
      lderr(cct) << __func__ << " peer " << *connection->peer_addrs
                 << " is using msgr V1 protocol" << dendl;
      return _fault();
    }
    ldout(cct, 1) << __func__ << " accept peer sent bad banner" << dendl;
    return _fault();
  }

  uint16_t payload_len;
  ceph::bufferlist bl;
  // 将节点视图缩到前缀后的长度字段再交给解码器。
  buffer->set_offset(banner_prefix_len);
  buffer->set_length(sizeof(ceph_le16));
  bl.push_back(std::move(buffer));
  auto ti = bl.cbegin();
  using ceph::decode;
  try {
    // 长度无法解码时走故障路径，不按未确定的大小分配。
    decode(payload_len, ti);
  } catch (const ceph::buffer::error &e) {
    lderr(cct) << __func__ << " decode banner payload len failed " << dendl;
    return _fault();
  }

  INTERCEPT(state == BANNER_CONNECTING ? 5 : 6);

  // 只读取声明的载荷字节，保留后续帧边界。
  return READ(payload_len, _handle_peer_banner_payload);
}

// 核对双向能力要求，再为后续控制帧选择修订版。
CtPtr ProtocolV2::_handle_peer_banner_payload(rx_buffer_t &&buffer, int r) {
  ldout(cct, 20) << __func__ << " r=" << r << dendl;

  // 载荷未读完时不使用局部能力值。
  if (r < 0) {
    ldout(cct, 1) << __func__ << " read peer banner payload failed r=" << r
                  << " (" << cpp_strerror(r) << ")" << dendl;
    return _fault();
  }

  uint64_t peer_supported_features;
  uint64_t peer_required_features;

  ceph::bufferlist bl;
  using ceph::decode;
  bl.push_back(std::move(buffer));
  auto ti = bl.cbegin();
  try {
    // 两个掩码按发送顺序解出，缺任意一个都不能完成协商。
    decode(peer_supported_features, ti);
    decode(peer_required_features, ti);
  } catch (const ceph::buffer::error &e) {
    lderr(cct) << __func__ << " decode banner payload failed " << dendl;
    return _fault();
  }

  ldout(cct, 1) << __func__ << " supported=" << std::hex
                << peer_supported_features << " required=" << std::hex
                << peer_required_features << std::dec << dendl;

  // Check feature bit compatibility

  uint64_t supported_features = CEPH_MSGR2_SUPPORTED_FEATURES;
  uint64_t required_features = CEPH_MSGR2_REQUIRED_FEATURES;

  // 对端不具备本地必需能力时终止连接并排入重置通知。
  if ((required_features & peer_supported_features) != required_features) {
    ldout(cct, 1) << __func__ << " peer does not support all required features"
                  << " required=" << std::hex << required_features
                  << " supported=" << std::hex << peer_supported_features
                  << std::dec << dendl;
    stop();
    connection->dispatch_queue->queue_reset(connection);
    return nullptr;
  }
  // 反向也要满足对端的全部要求，不能只检查本地需求。
  if ((supported_features & peer_required_features) != peer_required_features) {
    ldout(cct, 1) << __func__ << " we do not support all peer required features"
                  << " required=" << std::hex << peer_required_features
                  << " supported=" << supported_features << std::dec << dendl;
    stop();
    connection->dispatch_queue->queue_reset(connection);
    return nullptr;
  }

  // 保留帧协议能力供认证和压缩阶段查询。
  this->peer_supported_features = peer_supported_features;
  // 对端没有声明必需位时暂用二版要求初始化连接特性。
  if (peer_required_features == 0) {
    this->connection_features = msgr2_required;
  }

  // if the peer supports msgr2.1, switch to it
  // 收发方向必须同时切换，紧接的问候帧就使用选定格式。
  bool is_rev1 = HAVE_MSGR2_FEATURE(peer_supported_features, REVISION_1);
  tx_frame_asm.set_is_rev1(is_rev1);
  rx_frame_asm.set_is_rev1(is_rev1);

  // 保留发起与接入角色，后面核对实体类型时两侧依据不同。
  if (state == BANNER_CONNECTING) {
    state = HELLO_CONNECTING;
  }
  else {
    ceph_assert(state == BANNER_ACCEPTING);
    state = HELLO_ACCEPTING;
  }

  // 将本端类型和本端看到的目标地址一同告知对端。
  auto hello = HelloFrame::Encode(messenger->get_mytype(),
                                  connection->target_addr);

  INTERCEPT(state == HELLO_CONNECTING ? 7 : 8);

  // 问候写完转入通用读帧入口，收到对端问候后才执行保存的回调。
  return WRITE(hello, "hello frame", read_frame);
}

// 用对端问候确定连接策略，并在本地地址未知时尝试学习地址。
CtPtr ProtocolV2::handle_hello(ceph::bufferlist &payload)
{
  ldout(cct, 20) << __func__
		 << " payload.length()=" << payload.length() << dendl;

  // 握手已越过问候阶段时拒绝再次改变类型和策略。
  if (state != HELLO_CONNECTING && state != HELLO_ACCEPTING) {
    lderr(cct) << __func__ << " not in hello exchange state!" << dendl;
    return _fault();
  }

  // 取出对端自报的实体类型及它看到的本端地址。
  auto hello = HelloFrame::Decode(payload);

  ldout(cct, 5) << __func__ << " received hello:"
                << " peer_type=" << (int)hello.entity_type()
                << " peer_addr_for_me=" << hello.peer_addr() << dendl;

  sockaddr_storage ss;
  socklen_t len = sizeof(ss);
  // 查询套接字本地端点，供不采用对端报告地址时使用。
  getsockname(connection->cs.fd(), (sockaddr *)&ss, &len);
  ldout(cct, 5) << __func__ << " getsockname says I am " << (sockaddr *)&ss
		<< " when talking to " << connection->target_addr << dendl;

  // 尚无预期类型的接入侧从问候中确定对端身份类别。
  if (connection->get_peer_type() == -1) {
    connection->set_peer_type(hello.entity_type());

    ceph_assert(state == HELLO_ACCEPTING);
    // 按实体类别选择可靠性、待命和重置策略。
    connection->policy = messenger->get_policy(hello.entity_type());
    ldout(cct, 10) << __func__ << " accept of host_type "
                   << (int)hello.entity_type()
                   << ", policy.lossy=" << connection->policy.lossy
                   << " policy.server=" << connection->policy.server
                   << " policy.standby=" << connection->policy.standby
                   << " policy.resetcheck=" << connection->policy.resetcheck
                   << dendl;
  } else {
    ceph_assert(state == HELLO_CONNECTING);
    // 主动侧已有目标类型，不匹配时停止并通知重置。
    if (connection->get_peer_type() != hello.entity_type()) {
      ldout(cct, 1) << __func__ << " connection peer type does not match what"
                    << " peer advertises " << connection->get_peer_type()
                    << " != " << (int)hello.entity_type() << dendl;
      stop();
      connection->dispatch_queue->queue_reset(connection);
      return nullptr;
    }
  }

  // 仅在未公布地址或首地址没有具体 IP 时尝试补全。
  if (messenger->get_myaddrs().empty() ||
      messenger->get_myaddrs().front().is_blank_ip()) {
    entity_addr_t a;
    // 配置决定采用对端观察到的地址还是本地套接字地址。
    if (cct->_conf->ms_learn_addr_from_peer) {
      ldout(cct, 1) << __func__ << " peer " << connection->target_addr
		    << " says I am " << hello.peer_addr() << " (socket says "
		    << (sockaddr*)&ss << ")" << dendl;
      a = hello.peer_addr();
    } else {
      ldout(cct, 1) << __func__ << " socket to  " << connection->target_addr
		    << " says I am " << (sockaddr*)&ss
		    << " (peer says " << hello.peer_addr() << ")" << dendl;
      a.set_sockaddr((sockaddr *)&ss);
    }
    // 只学习地址，清掉本次连接使用的端口。
    a.set_type(entity_addr_t::TYPE_MSGR2); // anything but NONE; learned_addr ignores this
    a.set_port(0);
    // 学习地址会进入 Messenger 的锁域，先放开连接锁。
    connection->lock.unlock();
    messenger->learned_addr(a);
    if (cct->_conf->ms_inject_internal_delays &&
        cct->_conf->ms_inject_socket_failures) {
      if (rand() % cct->_conf->ms_inject_socket_failures == 0) {
        ldout(cct, 10) << __func__ << " sleep for "
                       << cct->_conf->ms_inject_internal_delays << dendl;
        utime_t t;
        t.set_from_double(cct->_conf->ms_inject_internal_delays);
        t.sleep();
      }
    }
    // 重取锁后必须确认等待期间协议仍允许主动握手继续。
    connection->lock.lock();
    // 此处只接受主动问候状态，其他状态直接结束本轮。
    if (state != HELLO_CONNECTING) {
      ldout(cct, 1) << __func__
                    << " state changed while learned_addr, mark_down or "
                    << " replacing must be happened just now" << dendl;
      return nullptr;
    }
  }



  CtPtr callback;
  // 一次性取走此前按角色保存的入口，避免重复执行。
  callback = bannerExchangeCallback;
  bannerExchangeCallback = nullptr;
  ceph_assert(callback);
  return callback;
}

// 从新帧前导开始一轮接收。
CtPtr ProtocolV2::read_frame() {
  // 已关闭时不再安装读回调。
  if (state == CLOSED) {
    return nullptr;
  }

  ldout(cct, 20) << __func__ << dendl;
  // 丢弃上一帧的前导、尾部和各段引用。
  rx_preamble.clear();
  rx_epilogue.clear();
  rx_segments_data.clear();

  // 按当前帧格式所需的线上字节数读取前导。
  return READ(rx_frame_asm.get_preamble_onwire_len(),
              handle_read_frame_preamble_main);
}

// 验证前导并在分配正文前决定是否需要限流。
CtPtr ProtocolV2::handle_read_frame_preamble_main(rx_buffer_t &&buffer, int r) {
  ldout(cct, 20) << __func__ << " r=" << r << dendl;

  // 前导读取出错时不能依据残缺数据决定段长度。
  if (r < 0) {
    ldout(cct, 1) << __func__ << " read frame preamble failed r=" << r
                  << dendl;
    return _fault();
  }

  // 保留前导节点供整帧拆解继续使用。
  rx_preamble.push_back(std::move(buffer));

  ldout(cct, 30) << __func__ << " preamble\n";
  rx_preamble.hexdump(*_dout);
  *_dout << dendl;

  try {
    // 解析标签及段布局，格式错误和认证错误都结束当前连接尝试。
    next_tag = rx_frame_asm.disassemble_preamble(rx_preamble);
  } catch (FrameError& e) {
    ldout(cct, 1) << __func__ << " " << e.what() << dendl;
    return _fault();
  } catch (ceph::crypto::onwire::MsgAuthError&) {
    ldout(cct, 1) << __func__ << "bad auth tag" << dendl;
    return _fault();
  }

  ldout(cct, 25) << __func__ << " disassembled preamble " << rx_frame_asm
                 << dendl;

  if (session_stream_handlers.rx) {
    ldout(cct, 30) << __func__ << " preamble after decrypt\n";
    rx_preamble.hexdump(*_dout);
    *_dout << dendl;
  }

  // does it need throttle?
  // 只有普通消息需要占用消息和分发额度。
  if (next_tag == Tag::MESSAGE) {
    // 握手期间收到普通消息属于协议错误。
    if (state != READY) {
      lderr(cct) << __func__ << " not in ready state!" << dendl;
      return _fault();
    }
    // 从识别出消息时开始计时，后续等待额度的时间也包括在内。
    recv_stamp = ceph_clock_now();
    state = THROTTLE_MESSAGE;
    return CONTINUE(throttle_message);
  } else {
    // 控制帧直接进入读段流程。
    return read_frame_segment();
  }
}

// 对校验通过的帧按标签分流。
CtPtr ProtocolV2::handle_read_frame_dispatch() {
  ldout(cct, 10) << __func__
                 << " tag=" << static_cast<uint32_t>(next_tag) << dendl;

  switch (next_tag) {
    // 已知控制标签交由载荷分派器继续核对协议状态。
    case Tag::HELLO:
    case Tag::AUTH_REQUEST:
    case Tag::AUTH_BAD_METHOD:
    case Tag::AUTH_REPLY_MORE:
    case Tag::AUTH_REQUEST_MORE:
    case Tag::AUTH_DONE:
    case Tag::AUTH_SIGNATURE:
    case Tag::CLIENT_IDENT:
    case Tag::SERVER_IDENT:
    case Tag::IDENT_MISSING_FEATURES:
    case Tag::SESSION_RECONNECT:
    case Tag::SESSION_RESET:
    case Tag::SESSION_RETRY:
    case Tag::SESSION_RETRY_GLOBAL:
    case Tag::SESSION_RECONNECT_OK:
    case Tag::KEEPALIVE2:
    case Tag::KEEPALIVE2_ACK:
    case Tag::ACK:
    case Tag::WAIT:
    case Tag::COMPRESSION_REQUEST:
    case Tag::COMPRESSION_DONE:
      return handle_frame_payload();
    case Tag::MESSAGE:
      // 普通消息还需从多段数据还原消息对象。
      return handle_message();
    default: {
      // 未识别的标签没有合法消费路径，按协议故障处理。
      lderr(cct) << __func__
                 << " received unknown tag=" << static_cast<uint32_t>(next_tag)
                 << dendl;
      return _fault();
    }
  }

  return nullptr;
}

// 为下一段保留位置，并按前导指定的长度和对齐读取。
CtPtr ProtocolV2::read_frame_segment() {
  // 现有段数就是下一段的零起始下标。
  size_t seg_idx = rx_segments_data.size();
  ldout(cct, 20) << __func__ << " seg_idx=" << seg_idx << dendl;
  // 先追加空槽，保证长度为零的段也保留位置。
  rx_segments_data.emplace_back();

  // 读取使用线上长度，可能与申请额度的逻辑长度不同。
  uint32_t onwire_len = rx_frame_asm.get_segment_onwire_len(seg_idx);
  // 零长度无需发起读操作，直接判断还有没有下一段。
  if (onwire_len == 0) {
    return _handle_read_frame_segment();
  }

  rx_buffer_t rx_buffer;
  // 从同一段描述取对齐要求，避免使用默认分配布局。
  uint16_t align = rx_frame_asm.get_segment_align(seg_idx);
  try {
    rx_buffer = ceph::buffer::ptr_node::create(ceph::buffer::create_aligned(
        onwire_len, align));
  } catch (const ceph::buffer::bad_alloc&) {
    // Catching because of potential issues with satisfying alignment.
    ldout(cct, 1) << __func__ << " can't allocate aligned rx_buffer"
                  << " len=" << onwire_len
                  << " align=" << align
                  << dendl;
    // 分配失败时经故障清理退还当前帧已占额度。
    return _fault();
  }

  // 转移对齐缓冲给续体，使其覆盖异步读取的整个期间。
  return READ_RXBUF(std::move(rx_buffer), handle_read_frame_segment);
}

// 接收非空段的完成结果并填入此前预留的槽位。
CtPtr ProtocolV2::handle_read_frame_segment(rx_buffer_t &&rx_buffer, int r) {
  ldout(cct, 20) << __func__ << " r=" << r << dendl;

  // 失败时不能把未填满的节点交给拆帧器。
  if (r < 0) {
    ldout(cct, 1) << __func__ << " read frame segment failed r=" << r << " ("
                  << cpp_strerror(r) << ")" << dendl;
    return _fault();
  }

  // 按读取顺序把节点移到末尾的空槽。
  rx_segments_data.back().push_back(std::move(rx_buffer));
  return _handle_read_frame_segment();
}

// 检查段数是否齐全，决定继续读段还是转向尾部。
CtPtr ProtocolV2::_handle_read_frame_segment() {
  // 包括空段在内都已占位时才进入尾部处理。
  if (rx_segments_data.size() == rx_frame_asm.get_num_segments()) {
    // OK, all segments planned to read are read. Can go with epilogue.
    uint32_t epilogue_onwire_len = rx_frame_asm.get_epilogue_onwire_len();
    // 当前格式没有尾部字节时仍需执行整帧校验。
    if (epilogue_onwire_len == 0) {
      return _handle_read_frame_epilogue_main();
    }
    // 有尾部时等它读满再校验。
    return READ(epilogue_onwire_len, handle_read_frame_epilogue_main);
  }
  // TODO: for makeshift only. This will be more generic and throttled
  // 按下一个段描述继续分配和读取。
  return read_frame_segment();
}

// 从控制帧的末段取载荷，按已筛选的标签选择协议步骤。
CtPtr ProtocolV2::handle_frame_payload() {
  ceph_assert(!rx_segments_data.empty());
  auto& payload = rx_segments_data.back();

  ldout(cct, 30) << __func__ << "\n";
  payload.hexdump(*_dout);
  *_dout << dendl;

  switch (next_tag) {
    case Tag::HELLO:
      // 用问候信息确定本连接的对端类型。
      return handle_hello(payload);
    case Tag::AUTH_REQUEST:
      // 首轮请求需要选择连接模式。
      return handle_auth_request(payload);
    case Tag::AUTH_BAD_METHOD:
      // 由客户端判断服务端允许的替代方案。
      return handle_auth_bad_method(payload);
    case Tag::AUTH_REPLY_MORE:
      // 客户端根据追加挑战生成下一轮凭据。
      return handle_auth_reply_more(payload);
    case Tag::AUTH_REQUEST_MORE:
      // 服务端把补充凭据交还原认证过程。
      return handle_auth_request_more(payload);
    case Tag::AUTH_DONE:
      // 客户端验证服务端最终答复。
      return handle_auth_done(payload);
    case Tag::AUTH_SIGNATURE:
      // 双方均需验证对端对握手记录的签名。
      return handle_auth_signature(payload);
    case Tag::CLIENT_IDENT:
      // 接入侧查找是否已有同一对端的连接。
      return handle_client_ident(payload);
    case Tag::SERVER_IDENT:
      // 主动侧核对服务端公布的地址。
      return handle_server_ident(payload);
    case Tag::IDENT_MISSING_FEATURES:
      // 必需特性缺失时不能转入就绪。
      return handle_ident_missing_features(payload);
    case Tag::SESSION_RECONNECT:
      // 服务端依据旧会话信息裁决恢复请求。
      return handle_reconnect(payload);
    case Tag::SESSION_RESET:
      // 对端要求重新交换身份，载荷决定重置范围。
      return handle_session_reset(payload);
    case Tag::SESSION_RETRY:
      // 调整本会话的重连轮次。
      return handle_session_retry(payload);
    case Tag::SESSION_RETRY_GLOBAL:
      // 调整跨连接共享的全局序号。
      return handle_session_retry_global(payload);
    case Tag::SESSION_RECONNECT_OK:
      // 用服务端已收位置裁剪重发队列。
      return handle_reconnect_ok(payload);
    case Tag::KEEPALIVE2:
      // 请求需要回显原时间戳。
      return handle_keepalive2(payload);
    case Tag::KEEPALIVE2_ACK:
      // 回显只更新保活进度。
      return handle_keepalive2_ack(payload);
    case Tag::ACK:
      // 独立确认负责回收可靠发送引用。
      return handle_message_ack(payload);
    case Tag::WAIT:
      // 竞争落败的一方进入等待。
      return handle_wait(payload);
    case Tag::COMPRESSION_REQUEST:
      // 服务端从客户端偏好中选择压缩算法。
      return handle_compression_request(payload);
    case Tag::COMPRESSION_DONE:
      // 客户端按回复安装压缩处理器。
      return handle_compression_done(payload);
    default:
      // 上游分流已排除其他标签，落到这里表示内部分派不一致。
      ceph_abort();
  }
  return nullptr;
}

// 完成会话建立，启动周期检查并放行握手期间积压的消息。
CtPtr ProtocolV2::ready() {
  ldout(cct, 25) << __func__ << dendl;

  // 清除本次恢复或替换标志，使以后可以再次竞争接管。
  reconnecting = false;
  replacing = false;

  // make sure no pending tick timer
  // 删除旧定时器，避免连接阶段和正常阶段重复唤醒。
  if (connection->last_tick_id) {
    connection->center->delete_time_event(connection->last_tick_id);
  }
  // 按连接给出的微秒间隔安排下一次检查。
  connection->last_tick_id = connection->center->create_time_event(
      connection->tick_interval_us(), connection->tick_handler);

  {
    // 在写锁下同时开放发送和检查积压，避免遗漏并发入队的唤醒。
    std::lock_guard<std::mutex> l(connection->write_lock);
    can_write = true;
    // 已有等待握手的消息时主动安排首次写事件。
    if (!out_queue.empty()) {
      connection->center->dispatch_event_external(connection->write_handler);
    }
  }

  connection->maybe_start_delay_thread();

  // 切入正常接收状态后才能接受普通消息前导。
  state = READY;
  ldout(cct, 1) << __func__ << " entity=" << peer_name << " client_cookie="
                << std::hex << client_cookie << " server_cookie="
                << server_cookie << std::dec << " in_seq=" << in_seq
                << " out_seq=" << out_seq << dendl;

  INTERCEPT(15);

  // 通过续体循环开始下一次读帧。
  return CONTINUE(read_frame);
}

// 接收可选的帧尾并转向统一的完整性检查。
CtPtr ProtocolV2::handle_read_frame_epilogue_main(rx_buffer_t &&buffer, int r)
{
  ldout(cct, 20) << __func__ << " r=" << r << dendl;

  // 帧尾读取失败时整帧不能交付。
  if (r < 0) {
    ldout(cct, 1) << __func__ << " read frame epilogue failed r=" << r
                  << " (" << cpp_strerror(r) << ")" << dendl;
    return _fault();
  }

  // 保留尾部节点直到各段验证完成。
  rx_epilogue.push_back(std::move(buffer));
  return _handle_read_frame_epilogue_main();
}

// 将前导、数据段与尾部一起拆解，区分无效帧与主动中止。
CtPtr ProtocolV2::_handle_read_frame_epilogue_main() {
  bool ok = false;
  try {
    // 格式或认证异常走故障恢复，正常返回值另行判断。
    ok = rx_frame_asm.disassemble_segments(rx_preamble, rx_segments_data.data(), rx_epilogue);
  } catch (FrameError& e) {
    ldout(cct, 1) << __func__ << " " << e.what() << dendl;
    return _fault();
  } catch (ceph::crypto::onwire::MsgAuthError&) {
    ldout(cct, 1) << __func__ << "bad auth tag" << dendl;
    return _fault();
  }

  // we do have a mechanism that allows transmitter to start sending message
  // and abort after putting entire data field on wire. This will be used by
  // the kernel client to avoid unnecessary buffering.
  // 发送方合法中止时放弃本帧，退还额度并继续读下一帧。
  if (!ok) {
    reset_throttle();
    state = READY;
    return CONTINUE(read_frame);
  }
  // 只有完整有效的帧才能进入标签分派。
  return handle_read_frame_dispatch();
}

// 将已限流的消息帧转成消息对象，按序号决定是否交付。
CtPtr ProtocolV2::handle_message() {
  ldout(cct, 20) << __func__ << dendl;
  // 后续路径以所有适用额度都已取得为前提。
  ceph_assert(state == THROTTLE_DONE);

  // 保留申请时的字节口径，供关闭回退或移交分发层。
  const size_t cur_msg_size = get_current_msg_size();
  // 先拆出二版专用消息头和三个载荷区。
  auto msg_frame = MessageFrame::Decode(rx_segments_data);

  // XXX: paranoid copy just to avoid oops
  ceph_msg_header2 current_header = msg_frame.header();

  ldout(cct, 5) << __func__
		<< " got " << msg_frame.front_len()
		<< " + " << msg_frame.middle_len()
		<< " + " << msg_frame.data_len()
		<< " byte message."
		<< " envelope type=" << current_header.type
		<< " src " << peer_name
		<< " off " << current_header.data_off
                << dendl;

  INTERCEPT(16);
  // 用各段实际长度和握手确认的来源构造通用消息头。
  ceph_msg_header header{current_header.seq,
                         current_header.tid,
                         current_header.type,
                         current_header.priority,
                         current_header.version,
                         ceph_le32(msg_frame.front_len()),
                         ceph_le32(msg_frame.middle_len()),
                         ceph_le32(msg_frame.data_len()),
                         current_header.data_off,
                         peer_name,
                         current_header.compat_version,
                         current_header.reserved,
                         ceph_le32(0)};
  // 帧层已完成校验，通用尾部保留消息标志。
  ceph_msg_footer footer{ceph_le32(0), ceph_le32(0),
	                 ceph_le32(0), ceph_le64(0), current_header.flags};

  // 交给通用解码器按消息类型创建具体对象并绑定连接。
  Message* _m = decode_message(cct, 0, header, footer,
      msg_frame.front(),
      msg_frame.middle(),
      msg_frame.data(),
      connection);
  // 解码失败时仍处于额度由协议持有的阶段，可经故障路径回退。
  if (!_m) {
    ldout(cct, 1) << __func__ << " decode message failed " << dendl;
    return _fault();
  }

  // 接管解码器返回的已有引用，不再增加引用计数。
  auto message = ceph::ref_t<Message>(_m, false); /* consume ref */
  _m = nullptr;
  // 越过限流回退区间，下面负责归还或移交各项额度。
  state = READ_MESSAGE_COMPLETE;

  // 关闭期间不再分发新消息，但仍需消费对端捎带的确认。
  if (connection->is_shutdown() || shutting_down) {
    ldout(cct, 10) << __func__ << " connection is shutdown, dropping incoming " << *message << dendl;

    // 尚未给消息绑定限流器，直接归还消息数、字节和分发额度。
    if (connection->policy.throttler_messages)
      connection->policy.throttler_messages->put();
    if (connection->policy.throttler_bytes)
      connection->policy.throttler_bytes->put(cur_msg_size);
    connection->dispatch_queue->dispatch_throttle_release(cur_msg_size);

    // 对端确认可能使本地待确认队列排空并触发关闭检查。
    handle_message_ack(current_header.ack_seq);
    // 继续读帧，以便接收其余在途确认。
    state = READY;
    return CONTINUE(read_frame);
  }

  INTERCEPT(17);

  // 将连接策略的两项额度交给消息对象管理。
  message->set_byte_throttler(connection->policy.throttler_bytes);
  message->set_message_throttler(connection->policy.throttler_messages);

  // store reservation size in message, so we don't get confused
  // by messages entering the dispatch queue through other paths.
  // 分发额度单独记账，正常分发后由 DispatchQueue 归还，消息析构不退这笔额度。
  message->set_dispatch_throttle_size(cur_msg_size);

  // 分别记录前导抵达、限流通过与解码完成的时间。
  message->set_recv_stamp(recv_stamp);
  message->set_throttle_stamp(throttle_stamp);
  message->set_recv_complete_stamp(ceph_clock_now());

  // check received seq#.  if it is old, drop the message.
  // note that incoming messages may skip ahead.  this is convenient for the
  // client side queueing because messages can't be renumbered, but the (kernel)
  // client will occasionally pull a message out of the sent queue to send
  // elsewhere.  in that case it doesn't matter if we "got" it or not.
  // 用已接受的最高序号判重，不要求序号严格连续。
  uint64_t cur_seq = in_seq;
  // 旧序号不再交付，也不会推进本端接收进度。
  if (message->get_seq() <= cur_seq) {
    ldout(cct, 0) << __func__ << " got old message " << message->get_seq()
                  << " <= " << cur_seq << " " << message << " " << *message
                  << ", discarding" << dendl;
    // 协商了重连序号且开启旧消息断言时，重复序号会触发断言。
    if (connection->has_feature(CEPH_FEATURE_RECONNECT_SEQ) &&
        cct->_conf->ms_die_on_old_message) {
      ceph_assert(0 == "old msgs despite reconnect_seq feature");
    }
    // 直接结束续体链，未恢复 READY、处理捎带确认或退还分发额度。
    return nullptr;
  }
  // 发现跳号时按配置决定是否断言，通常仍接受较新的消息。
  if (message->get_seq() > cur_seq + 1) {
    ldout(cct, 0) << __func__ << " missed message?  skipped from seq "
                  << cur_seq << " to " << message->get_seq() << dendl;
    if (cct->_conf->ms_die_on_skipped_message) {
      ceph_assert(0 == "skipped incoming seq");
    }
  }

#if defined(WITH_EVENTTRACE)
  if (message->get_type() == CEPH_MSG_OSD_OP ||
      message->get_type() == CEPH_MSG_OSD_OPREPLY) {
    utime_t ltt_processed_stamp = ceph_clock_now();
    double usecs_elapsed =
      ((double)(ltt_processed_stamp.to_nsec() - recv_stamp.to_nsec())) / 1000;
    ostringstream buf;
    if (message->get_type() == CEPH_MSG_OSD_OP)
      OID_ELAPSED_WITH_MSG(message, usecs_elapsed, "TIME_TO_DECODE_OSD_OP",
                           false);
    else
      OID_ELAPSED_WITH_MSG(message, usecs_elapsed, "TIME_TO_DECODE_OSD_OPREPLY",
                           false);
  }
#endif

  // note last received message.
  // 在分发前就记下接收进度，因此协议确认不能证明业务执行完成。
  in_seq = message->get_seq();
  ldout(cct, 5) << __func__ << " received message m=" << message
                << " seq=" << message->get_seq()
                << " from=" << message->get_source() << " type=" << header.type
                << " " << *message << dendl;

  bool need_dispatch_writer = false;
  // 可靠连接累积确认需求，有损连接跳过这次写唤醒。
  if (!connection->policy.lossy) {
    ack_left++;
    need_dispatch_writer = true;
  }

  // 在可能放锁调用上层之前先结束本帧的接收阶段。
  state = READY;

  ceph::mono_time fast_dispatch_time;

  if (connection->is_blackhole()) {
    ldout(cct, 10) << __func__ << " blackhole " << *message << dendl;
    goto out;
  }

  connection->logger->inc(l_msgr_recv_messages);
  connection->logger->inc(l_msgr_recv_bytes,
                          rx_frame_asm.get_frame_onwire_len());
  if (session_stream_handlers.rx) {
    connection->logger->inc(l_msgr_recv_encrypted_bytes,
                            rx_frame_asm.get_frame_onwire_len());
  }

  // 由 Messenger 先执行快速预处理，再选择具体分发路径。
  messenger->ms_fast_preprocess(message);
  fast_dispatch_time = ceph::mono_clock::now();
  connection->logger->tinc(l_msgr_running_recv_time,
			   fast_dispatch_time - connection->recv_start_time);
  if (connection->delay_state) {
    double delay_period = 0;
    if (rand() % 10000 < cct->_conf->ms_inject_delay_probability * 10000.0) {
      delay_period =
          cct->_conf->ms_inject_delay_max * (double)(rand() % 10000) / 10000.0;
      ldout(cct, 1) << "queue_received will delay after "
                    << (ceph_clock_now() + delay_period) << " on " << message
                    << " " << *message << dendl;
    }
    connection->delay_state->queue(delay_period, std::move(message));
  } else if (messenger->ms_can_fast_dispatch(*message)) {
    // 快速分发直接调用上层，须释放连接锁以允许回调操作连接。
    connection->lock.unlock();
    // fast_dispatch 按常量引用同步接收，std::move 在这里不会移走本地消息引用。
    connection->dispatch_queue->fast_dispatch(std::move(message));
    connection->recv_start_time = ceph::mono_clock::now();
    connection->logger->tinc(l_msgr_running_fast_dispatch_time,
                             connection->recv_start_time - fast_dispatch_time);
    // 重取锁后检查当前对象是否仍对应本轮接收。
    connection->lock.lock();
    // we might have been reused by another connection
    // let's check if that is the case
    // 若已被替换或停止，不再用旧消息更新新会话。
    if (state != READY) {
      // yes, that was the case, let's do nothing
      return nullptr;
    }
  } else {
    // 移交引用之前保存优先级，排队时用连接编号区分来源。
    auto p = message->get_priority();
    // 分发队列若已停止会直接返回，否则接管引用并唤醒分发线程。
    connection->dispatch_queue->enqueue(std::move(message), p, connection->conn_id);
  }

  // 处理反方向的累计确认，回收本端此前发送的消息。
  handle_message_ack(current_header.ack_seq);

 out:
  // 可靠连接仍可写时唤醒写线程，确认可捎带也可单独发送。
  if (need_dispatch_writer && connection->is_connected()) {
    connection->center->dispatch_event_external(connection->write_handler);
  }

  // 继续读下一帧，无需等分发线程取走消息或上层返回业务结果。
  return CONTINUE(read_frame);
}


// 第一关按消息条数申请，事件线程不阻塞等待额度。
CtPtr ProtocolV2::throttle_message() {
  ldout(cct, 20) << __func__ << dendl;

  // 未配置消息数限制时直接进入字节检查。
  if (connection->policy.throttler_messages) {
    ldout(cct, 10) << __func__ << " wants " << 1
                   << " message from policy throttler "
                   << connection->policy.throttler_messages->get_current()
                   << "/" << connection->policy.throttler_messages->get_max()
                   << dendl;
    // 申请失败保持当前阶段，下一次唤醒仍从消息数开始。
    if (!connection->policy.throttler_messages->get_or_fail()) {
      ldout(cct, 1) << __func__ << " wants 1 message from policy throttle "
                     << connection->policy.throttler_messages->get_current()
                     << "/" << connection->policy.throttler_messages->get_max()
                     << " failed, just wait." << dendl;
      // following thread pool deal with th full message queue isn't a
      // short time, so we can wait a ms.
      // 仅在没有登记的唤醒事件时添加重试定时器。
      if (connection->register_time_events.empty()) {
        connection->register_time_events.insert(
            // 将配置的微秒间隔直接交给事件中心。
            connection->center->create_time_event(cct->_conf->ms_client_throttle_retry_time_interval,
                                                  connection->wakeup_handler));
      }
      return nullptr;
    }
  }

  // 推进阶段后，故障回退才会归还已取得的消息名额。
  state = THROTTLE_BYTES;
  return CONTINUE(throttle_bytes);
}

// 第二关按正文逻辑长度申请连接策略的字节额度。
CtPtr ProtocolV2::throttle_bytes() {
  ldout(cct, 20) << __func__ << dendl;

  const size_t cur_msg_size = get_current_msg_size();
  // 空正文无需等待字节容量。
  if (cur_msg_size) {
    // 未配置字节限流器时仍须继续检查分发队列。
    if (connection->policy.throttler_bytes) {
      ldout(cct, 10) << __func__ << " wants " << cur_msg_size
                     << " bytes from policy throttler "
                     << connection->policy.throttler_bytes->get_current() << "/"
                     << connection->policy.throttler_bytes->get_max() << dendl;
      // 额度不足时保留前一步的消息名额。
      if (!connection->policy.throttler_bytes->get_or_fail(cur_msg_size)) {
        ldout(cct, 1) << __func__ << " wants " << cur_msg_size
                       << " bytes from policy throttler "
                       << connection->policy.throttler_bytes->get_current()
                       << "/" << connection->policy.throttler_bytes->get_max()
                       << " failed, just wait." << dendl;
        // following thread pool deal with th full message queue isn't a
        // short time, so we can wait a ms.
        // 复用已有唤醒安排，避免同一帧反复注册定时器。
        if (connection->register_time_events.empty()) {
          connection->register_time_events.insert(
              connection->center->create_time_event(
                        cct->_conf->ms_client_throttle_retry_time_interval,
                        connection->wakeup_handler));
        }
        return nullptr;
      }
    }
  }

  // 切换阶段后重试不会再次扣减连接字节额度。
  state = THROTTLE_DISPATCH_QUEUE;
  return CONTINUE(throttle_dispatch_queue);
}

// 最后一关为等待分发的消息预留队列字节容量。
CtPtr ProtocolV2::throttle_dispatch_queue() {
  ldout(cct, 20) << __func__ << dendl;

  const size_t cur_msg_size = get_current_msg_size();
  // 非空正文才向共享分发队列申请额度。
  if (cur_msg_size) {
    // 申请失败时前两项额度继续由协议持有。
    if (!connection->dispatch_queue->dispatch_throttler.get_or_fail(
            cur_msg_size)) {
      ldout(cct, 1)
          << __func__ << " wants " << cur_msg_size
          << " bytes from dispatch throttle "
          << connection->dispatch_queue->dispatch_throttler.get_current() << "/"
          << connection->dispatch_queue->dispatch_throttler.get_max()
          << " failed, just wait." << dendl;
      // following thread pool deal with th full message queue isn't a
      // short time, so we can wait a ms.
      // 登记一次唤醒后交还事件循环，保留当前帧前导。
      if (connection->register_time_events.empty()) {
        connection->register_time_events.insert(
            connection->center->create_time_event(cct->_conf->ms_client_throttle_retry_time_interval,
                                                  connection->wakeup_handler));
      }
      return nullptr;
    }
  }

  // 记录限流结束时刻，区分等待容量与实际读段耗时。
  throttle_stamp = ceph_clock_now();
  // 标记额度已齐，若后续读取失败仍由协议统一归还。
  state = THROTTLE_DONE;

  // 此时才根据前导分配各段的接收缓冲。
  return read_frame_segment();
}

// 回显保活时间戳，让发起方能识别本次探测。
CtPtr ProtocolV2::handle_keepalive2(ceph::bufferlist &payload)
{
  ldout(cct, 20) << __func__
		 << " payload.length()=" << payload.length() << dendl;

  // 只在正常收发阶段应答保活。
  if (state != READY) {
    lderr(cct) << __func__ << " not in ready state!" << dendl;
    return _fault();
  }

  // 取出请求携带的时间戳供原样回显。
  auto keepalive_frame = KeepAliveFrame::Decode(payload);

  ldout(cct, 30) << __func__ << " got KEEPALIVE2 tag ..." << dendl;

  // 持写锁将回包追加到待写缓冲，避免与其他写工作交错。
  connection->write_lock.lock();
  auto keepalive_ack_frame = KeepAliveFrameAck::Encode(keepalive_frame.timestamp());
  // 追加失败须先解写锁，故障路径会再次获取它。
  if (!append_frame(keepalive_ack_frame)) {
    connection->write_lock.unlock();
    return _fault();
  }
  // 回包已在连接缓冲中，释放写锁后再调度发送。
  connection->write_lock.unlock();

  ldout(cct, 20) << __func__ << " got KEEPALIVE2 "
                 << keepalive_frame.timestamp() << dendl;
  // 本地最后收到保活的时间取当前时刻。
  connection->set_last_keepalive(ceph_clock_now());

  // 写入口仍开放时安排发送刚追加的回包。
  if (is_connected()) {
    connection->center->dispatch_event_external(connection->write_handler);
  }

  return CONTINUE(read_frame);
}

// 处理保活回显，更新连接的探测进度。
CtPtr ProtocolV2::handle_keepalive2_ack(ceph::bufferlist &payload)
{
  ldout(cct, 20) << __func__
		 << " payload.length()=" << payload.length() << dendl;

  // 握手期间收到回显视为状态不符。
  if (state != READY) {
    lderr(cct) << __func__ << " not in ready state!" << dendl;
    return _fault();
  }

  auto keepalive_ack_frame = KeepAliveFrameAck::Decode(payload);
  // 使用原请求时间戳，不以本地接收时刻替代。
  connection->set_last_keepalive_ack(keepalive_ack_frame.timestamp());
  ldout(cct, 20) << __func__ << " got KEEPALIVE_ACK" << dendl;

  return CONTINUE(read_frame);
}

// 将独立确认帧转入与消息头捎带确认相同的回收逻辑。
CtPtr ProtocolV2::handle_message_ack(ceph::bufferlist &payload)
{
  ldout(cct, 20) << __func__
		 << " payload.length()=" << payload.length() << dendl;

  // 会话尚未就绪时不能用确认帧推进发送队列。
  if (state != READY) {
    lderr(cct) << __func__ << " not in ready state!" << dendl;
    return _fault();
  }

  // 按序号累计回收后继续读取，不产生新的确认帧。
  auto ack = AckFrame::Decode(payload);
  handle_message_ack(ack.seq());
  return CONTINUE(read_frame);
}

/* Client Protocol Methods */

// 主动侧首次读事件建立版本交换的返回入口。
CtPtr ProtocolV2::start_client_banner_exchange() {
  ldout(cct, 20) << __func__ << dendl;

  INTERCEPT(1);

  // 标明本端发起连接，以便问候时核对既定目标。
  state = BANNER_CONNECTING;

  // 为这次握手取得 Messenger 范围的递增序号。
  global_seq = messenger->get_global_seq();

  // 保存主动侧回调，版本和问候交换完再开始认证。
  return _banner_exchange(CONTINUATION(post_client_banner_exchange));
}

// 主动侧收到问候后先发认证材料。
CtPtr ProtocolV2::post_client_banner_exchange() {
  ldout(cct, 20) << __func__ << dendl;

  // 先进入等待认证答复的状态，再调用可能释放锁的认证客户端。
  state = AUTH_CONNECTING;

  // 首轮使用无参数入口，由认证客户端选择起始方案。
  return send_auth_request();
}

// 向认证客户端取得本轮使用的方法、连接模式偏好和请求载荷。
CtPtr ProtocolV2::send_auth_request(std::vector<uint32_t> &allowed_methods) {
  ceph_assert(messenger->auth_client);
  ldout(cct, 20) << __func__ << " peer_type " << (int)connection->peer_type
		 << " auth_client " << messenger->auth_client << dendl;

  ceph::bufferlist bl;
  std::vector<uint32_t> preferred_modes;
  // 保留认证元数据引用，使锁外调用期间对象仍然有效。
  auto am = auth_meta;
  // 释放连接锁后进入外部认证实现，避免回调重入时持有该锁。
  connection->lock.unlock();
  // 实际方案由认证客户端生成，本函数没有直接筛选传入的方法列表。
  int r = messenger->auth_client->get_auth_request(
    connection, am.get(),
    &am->auth_method, &preferred_modes, &bl);
  // 重新持锁才能决定本次认证输出是否仍属于当前握手。
  connection->lock.lock();
  // 若期间已离开认证阶段，放弃本轮输出。
  if (state != AUTH_CONNECTING) {
    ldout(cct, 1) << __func__ << " state changed!" << dendl;
    return _fault();
  }
  // 本地无法生成请求时停止并通知重置，不再等待服务端。
  if (r < 0) {
    ldout(cct, 0) << __func__ << " get_initial_auth_request returned " << r
		  << dendl;
    stop();
    connection->dispatch_queue->queue_reset(connection);
    return nullptr;
  }

  INTERCEPT(9);

  // 将选定方法和按偏好排列的模式与凭据一起发送。
  auto frame = AuthRequestFrame::Encode(auth_meta->auth_method, preferred_modes,
                                        bl);
  // 写完回到读帧入口，允许服务端提出追加挑战。
  return WRITE(frame, "auth request", read_frame);
}

// 服务端拒绝当前方案后，由认证客户端判断能否改用其他方案。
CtPtr ProtocolV2::handle_auth_bad_method(ceph::bufferlist &payload) {
  ldout(cct, 20) << __func__
		 << " payload.length()=" << payload.length() << dendl;

  // 只有等待认证结果时才允许重选方法。
  if (state != AUTH_CONNECTING) {
    lderr(cct) << __func__ << " not in auth connect state!" << dendl;
    return _fault();
  }

  // 解出被拒绝的方法、错误码及服务端允许的范围。
  auto bad_method = AuthBadMethodFrame::Decode(payload);
  ldout(cct, 1) << __func__ << " method=" << bad_method.method()
		<< " result " << cpp_strerror(bad_method.result())
                << ", allowed methods=" << bad_method.allowed_methods()
		<< ", allowed modes=" << bad_method.allowed_modes()
                << dendl;
  ceph_assert(messenger->auth_client);
  // 留住当前元数据，再放锁交由认证客户端处理拒绝信息。
  auto am = auth_meta;
  connection->lock.unlock();
  // 把对端允许的方法和模式一起交给选择下一方案的实现。
  int r = messenger->auth_client->handle_auth_bad_method(
    connection,
    am.get(),
    bad_method.method(), bad_method.result(),
    bad_method.allowed_methods(),
    bad_method.allowed_modes());
  // 重新持锁后同时检查连接状态和认证客户端的返回码。
  connection->lock.lock();
  // 认证已中断或没有可用替代方案时进入故障策略。
  if (state != AUTH_CONNECTING || r < 0) {
    return _fault();
  }
  // 允许重试时重新生成整份认证请求。
  return send_auth_request(bad_method.allowed_methods());
}

// 多轮认证期间根据服务端的挑战生成补充材料。
CtPtr ProtocolV2::handle_auth_reply_more(ceph::bufferlist &payload)
{
  ldout(cct, 20) << __func__
		 << " payload.length()=" << payload.length() << dendl;

  // 认证已经结束时不能再次提交挑战响应。
  if (state != AUTH_CONNECTING) {
    lderr(cct) << __func__ << " not in auth connect state!" << dendl;
    return _fault();
  }

  // 从控制帧提取认证后端需要的挑战载荷。
  auto auth_more = AuthReplyMoreFrame::Decode(payload);
  ldout(cct, 5) << __func__
                << " auth reply more len=" << auth_more.auth_payload().length()
                << dendl;
  ceph_assert(messenger->auth_client);
  ceph::bufferlist reply;
  // 跨越解锁区间保留本轮认证上下文。
  auto am = auth_meta;
  connection->lock.unlock();
  // 由认证客户端填充回复缓冲，协议层不解释凭据内容。
  int r = messenger->auth_client->handle_auth_reply_more(
    connection, am.get(), auth_more.auth_payload(), &reply);
  // 回到连接锁内后先确认仍在等待认证。
  connection->lock.lock();
  if (state != AUTH_CONNECTING) {
    ldout(cct, 1) << __func__ << " state changed!" << dendl;
    return _fault();
  }
  // 认证后端生成回复失败时不发送空的补充材料。
  if (r < 0) {
    lderr(cct) << __func__ << " auth_client handle_auth_reply_more returned "
	       << r << dendl;
    return _fault();
  }
  // 沿用当前方法，只发送本轮新增的回复。
  auto more_reply = AuthRequestMoreFrame::Encode(reply);
  return WRITE(more_reply, "auth request more", read_frame);
}

// 验证认证完成帧，取得会话材料并开始双向握手签名。
CtPtr ProtocolV2::handle_auth_done(ceph::bufferlist &payload)
{
  ldout(cct, 20) << __func__
		 << " payload.length()=" << payload.length() << dendl;

  // 在错误阶段收到完成帧不能切换收发处理器。
  if (state != AUTH_CONNECTING) {
    lderr(cct) << __func__ << " not in auth connect state!" << dendl;
    return _fault();
  }

  // 解出服务端分配的身份、选定模式和最终认证答复。
  auto auth_done = AuthDoneFrame::Decode(payload);

  ceph_assert(messenger->auth_client);
  // 在调用外部实现前持有元数据引用并释放连接锁。
  auto am = auth_meta;
  connection->lock.unlock();
  // 由认证客户端验证答复并写入会话密钥与连接秘密。
  int r = messenger->auth_client->handle_auth_done(
    connection,
    am.get(),
    auth_done.global_id(),
    auth_done.con_mode(),
    auth_done.auth_payload(),
    &am->session_key,
    &am->connection_secret);
  // 锁外可能发生关闭，重取锁后先检查阶段再采用结果。
  connection->lock.lock();
  if (state != AUTH_CONNECTING) {
    ldout(cct, 1) << __func__ << " state changed!" << dendl;
    return _fault();
  }
  // 验证失败时禁止安装本轮流处理器。
  if (r < 0) {
    return _fault();
  }
  // 仅在本地验证通过后采用服务端返回的连接模式。
  auth_meta->con_mode = auth_done.con_mode();
  bool is_rev1 = HAVE_MSGR2_FEATURE(peer_supported_features, REVISION_1);
  // 安全模式按帧修订版选择 nonce 格式并使用默认收发方向，其他模式返回空处理器。
  session_stream_handlers = ceph::crypto::onwire::rxtx_t::create_handler_pair(
      cct, *auth_meta, /*new_nonce_format=*/is_rev1, /*crossed=*/false);

  // 接下来必须核验对端签名，尚不能收发普通消息。
  state = AUTH_CONNECTING_SIGN;

  // 有会话密钥时签署收到的握手记录，否则使用默认摘要。
  const auto sig = auth_meta->session_key.empty() ? sha256_digest_t() :
    auth_meta->session_key.hmac_sha256(cct, pre_auth.rxbuf);
  auto sig_frame = AuthSignatureFrame::Encode(sig);
  // 签名帧本身不参与记录，发送记录仍须保留供验签。
  pre_auth.enabled = false;
  pre_auth.rxbuf.clear();
  // 将签名作为切换流处理器后的控制帧发出。
  return WRITE(sig_frame, "auth signature", read_frame);
}

// 主动侧完成验签后检查是否还需协商压缩。
CtPtr ProtocolV2::finish_client_auth() {
  ldout(cct, 20) << __func__ << dendl;
  // 对端声明支持压缩协商时先交换意愿和算法。
  if (HAVE_MSGR2_FEATURE(peer_supported_features, COMPRESSION)) {
    return send_compression_request();
  }

  // 未声明该能力时直接决定新建还是重连。
  return start_session_connect();
}

// 接入侧根据对端能力限定下一帧应处的协议阶段。
CtPtr ProtocolV2::finish_server_auth() {
  ldout(cct, 20) << __func__ << dendl;
  // server had sent AuthDone and client responded with correct pre-auth
  // signature. 
  // We can start conditioanl msgr protocol
  // 宣布支持压缩的对端应先提交压缩请求。
  if (HAVE_MSGR2_FEATURE(peer_supported_features, COMPRESSION)) {
    state = COMPRESSION_ACCEPTING;
  } else {
    // No msgr protocol features to process
    // we can start accepting new sessions/reconnects.
    // 否则直接等待客户端身份或恢复请求。
    state = SESSION_ACCEPTING;
  }

  return CONTINUE(read_frame);
}

// 以服务端是否分配过会话标识选择主动建连路径。
CtPtr ProtocolV2::start_session_connect() {
  // 尚未取得服务端标识时只能走身份交换。
  if (!server_cookie) {
    ldout(cct, 20) << __func__ << " starting a new session" << dendl;
    // 新会话没有重连轮次，必须从零开始。
    ceph_assert(connect_seq == 0);
    state = SESSION_CONNECTING;
    // 以客户端身份声明开始新会话协商。
    return send_client_ident();
  } else {  // reconnecting to previous session
    ldout(cct, 20) << __func__ << " reconnecting to session" << dendl;
    // 已有服务端标识时用正轮次请求恢复。
    state = SESSION_RECONNECTING;
    ceph_assert(connect_seq > 0);
    // 提交旧会话的接收进度，等待服务端裁决。
    return send_reconnect();
  }
}

// 构造新会话的客户端身份声明。
CtPtr ProtocolV2::send_client_ident() {
  ldout(cct, 20) << __func__ << dendl;

  // 可靠连接只在尚无标识时生成非零值，中断后可沿用它。
  if (!connection->policy.lossy && !client_cookie) {
    client_cookie = ceph::util::generate_random_number<uint64_t>(1, -1ll);
  }

  uint64_t flags = 0;
  // 将本地有损策略编码为连接标志。
  if (connection->policy.lossy) {
    flags |= CEPH_MSG_CONNECT_LOSSY;
  }

  // 同时通告地址、目标、实体编号、全局序号、消息能力和会话标识。
  auto client_ident = ClientIdentFrame::Encode(
      messenger->get_myaddrs(),
      connection->target_addr,
      messenger->get_myname().num(),
      global_seq,
      connection->policy.features_supported,
      connection->policy.features_required | msgr2_required,
      flags,
      client_cookie);

  ldout(cct, 5) << __func__ << " sending identification: "
                << "addrs=" << messenger->get_myaddrs()
                << " target=" << connection->target_addr
                << " gid=" << messenger->get_myname().num()
                << " global_seq=" << global_seq
                << " features_supported=" << std::hex
                << connection->policy.features_supported
                << " features_required="
		            << (connection->policy.features_required | msgr2_required)
                << " flags=" << flags
                << " cookie=" << client_cookie << std::dec << dendl;

  INTERCEPT(11);

  // 等待服务端确认身份或报告缺失特性。
  return WRITE(client_ident, "client ident", read_frame);
}

// 请求沿用已有会话，并告知服务端哪些消息无需再发。
CtPtr ProtocolV2::send_reconnect() {
  ldout(cct, 20) << __func__ << dendl;

  // 双方标识随全局序号、会话轮次和本端接收位置一同发送。
  auto reconnect = ReconnectFrame::Encode(messenger->get_myaddrs(),
                                          client_cookie,
                                          server_cookie,
                                          global_seq,
                                          connect_seq,
                                          in_seq);

  ldout(cct, 5) << __func__ << " reconnect to session: client_cookie="
                << std::hex << client_cookie << " server_cookie="
                << server_cookie << std::dec
                << " gs=" << global_seq << " cs=" << connect_seq
                << " ms=" << in_seq << dendl;

  INTERCEPT(13);

  // 写完等候重连裁决，此时发送队列仍未放行。
  return WRITE(reconnect, "reconnect", read_frame);
}

// 处理服务端指出的客户端消息能力缺口。
CtPtr ProtocolV2::handle_ident_missing_features(ceph::bufferlist &payload)
{
  ldout(cct, 20) << __func__
		 << " payload.length()=" << payload.length() << dendl;

  // 只有新建会话交换身份时预期收到该回复。
  if (state != SESSION_CONNECTING) {
    lderr(cct) << __func__ << " not in session connect state!" << dendl;
    return _fault();
  }

  // 解出缺失位用于报告，本次连接无法继续。
  auto ident_missing =
      IdentMissingFeaturesFrame::Decode(payload);
  lderr(cct) << __func__
             << " client does not support all server features: " << std::hex
             << ident_missing.features() << std::dec << dendl;

  return _fault();
}

// 恢复遭拒后按对端要求决定是否连旧消息一起放弃。
CtPtr ProtocolV2::handle_session_reset(ceph::bufferlist &payload)
{
  ldout(cct, 20) << __func__
		 << " payload.length()=" << payload.length() << dendl;

  // 新建会话阶段没有可供此回复重置的恢复尝试。
  if (state != SESSION_RECONNECTING) {
    lderr(cct) << __func__ << " not in session reconnect state!" << dendl;
    return _fault();
  }

  auto reset = ResetFrame::Decode(payload);

  ldout(cct, 1) << __func__ << " received session reset full=" << reset.full()
                << dendl;
  // 完全重置会清空队列和双方标识，并通知上层远端重置。
  if (reset.full()) {
    reset_session();
  } else {
    // 部分重置保留客户端标识和待发消息，只重置恢复依据及接收序号。
    server_cookie = 0;
    connect_seq = 0;
    in_seq = 0;
  }

  // 两种重置都在当前握手内改走新身份交换。
  state = SESSION_CONNECTING;
  return send_client_ident();
}

// 根据服务端已见的会话轮次重新提出恢复请求。
CtPtr ProtocolV2::handle_session_retry(ceph::bufferlist &payload)
{
  ldout(cct, 20) << __func__
		 << " payload.length()=" << payload.length() << dendl;

  // 轮次纠正只能应用于正在恢复的会话。
  if (state != SESSION_RECONNECTING) {
    lderr(cct) << __func__ << " not in session reconnect state!" << dendl;
    return _fault();
  }

  auto retry = RetryFrame::Decode(payload);
  // 取对端记录的下一轮，避免再被判为过时请求。
  connect_seq = retry.connect_seq() + 1;

  ldout(cct, 1) << __func__
                << " received session retry connect_seq=" << retry.connect_seq()
                << ", inc to cs=" << connect_seq << dendl;

  // 沿用当前连接和全局序号重新发送。
  return send_reconnect();
}

// 按服务端已见的全局序号调整本地 Messenger 计数。
CtPtr ProtocolV2::handle_session_retry_global(ceph::bufferlist &payload)
{
  ldout(cct, 20) << __func__
		 << " payload.length()=" << payload.length() << dendl;

  // 非重连阶段不接受全局序号纠正。
  if (state != SESSION_RECONNECTING) {
    lderr(cct) << __func__ << " not in session reconnect state!" << dendl;
    return _fault();
  }

  auto retry = RetryGlobalFrame::Decode(payload);
  // 用对端记录作下界取得新值，避免只改本连接的快照。
  global_seq = messenger->get_global_seq(retry.global_seq());

  ldout(cct, 1) << __func__ << " received session retry global global_seq="
                << retry.global_seq() << ", choose new gs=" << global_seq
                << dendl;

  // 保持会话轮次不变，以新全局序号重试。
  return send_reconnect();
}

// 对端在连接竞争中要求本次主动尝试让步。
CtPtr ProtocolV2::handle_wait(ceph::bufferlist &payload) {
  ldout(cct, 20) << __func__
		 << " received WAIT (connection race)"
		 << " payload.length()=" << payload.length()
		 << dendl;

  // 新建和重连都可能发生双方同时发起的竞争。
  if (state != SESSION_CONNECTING && state != SESSION_RECONNECTING) {
    lderr(cct) << __func__ << " not in session (re)connect state!" << dendl;
    return _fault();
  }

  // WAIT 在主动握手区间之外，有损连接会停止，走到重试分支时才用最大退避。
  state = WAIT;
  WaitFrame::Decode(payload);
  return _fault();
}

// 服务端同意恢复后，从它尚未接收的位置继续发送。
CtPtr ProtocolV2::handle_reconnect_ok(ceph::bufferlist &payload)
{
  ldout(cct, 20) << __func__
		 << " payload.length()=" << payload.length() << dendl;

  // 仅在等待重连结果时才能按回复裁剪重发队列。
  if (state != SESSION_RECONNECTING) {
    lderr(cct) << __func__ << " not in session reconnect state!" << dendl;
    return _fault();
  }

  // 读取对端已接收的最高消息序号。
  auto reconnect_ok = ReconnectOkFrame::Decode(payload);
  ldout(cct, 5) << __func__
                << " reconnect accepted: sms=" << reconnect_ok.msg_seq()
                << dendl;

  // 删除已收前缀并校正下一次编号的基数，防止重发已确认消息。
  out_seq = discard_requeued_up_to(out_seq, reconnect_ok.msg_seq());

  // 恢复成功后清空此前累计的重试延迟。
  backoff = utime_t();
  ldout(cct, 10) << __func__ << " reconnect success " << connect_seq
                 << ", lossy = " << connection->policy.lossy << ", features "
                 << connection->get_features() << dendl;

  if (connection->delay_state) {
    ceph_assert(connection->delay_state->ready());
  }

  // 普通连接通知进入分发队列，快速通知在当前路径调用。
  connection->dispatch_queue->queue_connect(connection);
  messenger->ms_deliver_handle_fast_connect(connection);

  // 通知发出后才开放积压消息并恢复读帧。
  return ready();
}

// 主动侧确认服务端身份，发布本次连接可用的消息特性。
CtPtr ProtocolV2::handle_server_ident(ceph::bufferlist &payload)
{
  ldout(cct, 20) << __func__
		 << " payload.length()=" << payload.length() << dendl;

  // 服务端身份只能完成新会话握手。
  if (state != SESSION_CONNECTING) {
    lderr(cct) << __func__ << " not in session connect state!" << dendl;
    return _fault();
  }

  // 解出服务端声明的地址、标识、序号和连接策略。
  auto server_ident = ServerIdentFrame::Decode(payload);
  ldout(cct, 5) << __func__ << " received server identification:"
                << " addrs=" << server_ident.addrs()
                << " gid=" << server_ident.gid()
                << " global_seq=" << server_ident.global_seq()
                << " features_supported=" << std::hex
                << server_ident.supported_features()
                << " features_required=" << server_ident.required_features()
                << " flags=" << server_ident.flags()
                << " cookie=" << server_ident.cookie() << std::dec << dendl;

  // is this who we intended to talk to?
  // be a bit forgiving here, since we may be connecting based on addresses parsed out
  // of mon_host or something.
  // 服务端地址集合必须包含本次实际连接的目标。
  if (!server_ident.addrs().contains(connection->target_addr)) {
    ldout(cct,1) << __func__ << " peer identifies as " << server_ident.addrs()
		 << ", does not include " << connection->target_addr << dendl;
    return _fault();
  }

  // 保存服务端标识供以后选择是否可以恢复。
  server_cookie = server_ident.cookie();

  // 用完整地址集合更新连接，并保存入站消息所用的来源身份。
  connection->set_peer_addrs(server_ident.addrs());
  peer_name = entity_name_t(connection->get_peer_type(), server_ident.gid());
  // 后续编码只采用策略与服务端都支持的消息特性。
  connection->set_features(server_ident.supported_features() &
                           connection->policy.features_supported);
  // 记录对端全局序号，供以后裁决连接竞争。
  peer_global_seq = server_ident.global_seq();

  // 以服务端最终返回的标志确定是否保留待确认副本。
  connection->policy.lossy = server_ident.flags() & CEPH_MSG_CONNECT_LOSSY;

  // 握手成功，下一次连续失败重新从初始延迟起步。
  backoff = utime_t();
  ldout(cct, 10) << __func__ << " connect success " << connect_seq
                 << ", lossy = " << connection->policy.lossy << ", features "
                 << connection->get_features() << dendl;

  if (connection->delay_state) {
    ceph_assert(connection->delay_state->ready());
  }

  // 排入普通连接通知并直接调用快速连接通知。
  connection->dispatch_queue->queue_connect(connection);
  messenger->ms_deliver_handle_fast_connect(connection);

  // 在通知之后切换到可写状态并开始读消息。
  return ready();
}

// 主动侧在已确定安全模式后提出压缩偏好。
CtPtr ProtocolV2::send_compression_request() {
  // 等待协商答复期间不能接受会话身份帧。
  state = COMPRESSION_CONNECTING;

  const entity_type_t peer_type = connection->get_peer_type();
  // 连接是否安全会影响该类对端可采用的压缩模式。
  comp_meta.con_mode =
    static_cast<Compressor::CompressionMode>(
      messenger->comp_registry.get_mode(peer_type, auth_meta->is_mode_secure()));
  // 取得按本地偏好排列的算法，连同是否启用的意愿发送。
  const auto preferred_methods = messenger->comp_registry.get_methods(peer_type);
  auto comp_req_frame = CompressionRequestFrame::Encode(comp_meta.is_compress(), preferred_methods);

  INTERCEPT(19);
  // 等服务端选定算法后再创建压缩处理器。
  return WRITE(comp_req_frame, "compression request", read_frame);
}

// 主动侧根据服务端答复确定最终压缩设置。
CtPtr ProtocolV2::handle_compression_done(ceph::bufferlist &payload) {
  // 拒绝在压缩协商以外的阶段更换算法。
  if (state != COMPRESSION_CONNECTING) {
    lderr(cct) << __func__ << " state changed!" << dendl;
    return _fault();
  }

  // 解出服务端选择的算法和是否启用压缩。
  auto response = CompressionDoneFrame::Decode(payload);
  ldout(cct, 10) << __func__ << " CompressionDoneFrame(is_compress=" << response.is_compress()
		 << ", method=" << response.method() << ")" << dendl;

  comp_meta.con_method = static_cast<Compressor::CompressionAlgorithm>(response.method());
  // 双方启用意愿不一致时关闭压缩。
  if (comp_meta.is_compress() != response.is_compress()) {
    comp_meta.con_mode = Compressor::COMP_NONE;
  }
  // 未启用压缩或压缩器创建失败时返回空处理器，发送端还会按最小字节数筛选帧。
  session_compression_handlers = ceph::compression::onwire::rxtx_t::create_handler_pair(
    cct, comp_meta, messenger->comp_registry.get_min_compression_size(connection->get_peer_type()));

  // 压缩协商结束后才发送身份或重连请求。
  return start_session_connect();
}

/* Server Protocol Methods */

// 被动侧启动共用版本交换，保留自己的认证入口。
CtPtr ProtocolV2::start_server_banner_exchange() {
  ldout(cct, 20) << __func__ << dendl;

  INTERCEPT(2);

  // 标明接入角色，由后续问候确定对端类型。
  state = BANNER_ACCEPTING;

  // 双方问候完成后返回接入侧等待请求的步骤。
  return _banner_exchange(CONTINUATION(post_server_banner_exchange));
}

// 接入侧让客户端先选择认证方法。
CtPtr ProtocolV2::post_server_banner_exchange() {
  ldout(cct, 20) << __func__ << dendl;

  // 进入允许首轮认证请求的状态后继续读控制帧。
  state = AUTH_ACCEPTING;

  return CONTINUE(read_frame);
}

// 根据客户端的认证方法和模式偏好选择双方可用的连接模式。
CtPtr ProtocolV2::handle_auth_request(ceph::bufferlist &payload) {
  ldout(cct, 20) << __func__ << " payload.length()=" << payload.length()
                 << dendl;

  // 首轮请求不能覆盖正在进行的追加认证。
  if (state != AUTH_ACCEPTING) {
    lderr(cct) << __func__ << " not in auth accept state!" << dendl;
    return _fault();
  }

  // 取出请求方法、偏好列表及交给认证后端的载荷。
  auto request = AuthRequestFrame::Decode(payload);
  ldout(cct, 10) << __func__ << " AuthRequest(method=" << request.method()
		 << ", preferred_modes=" << request.preferred_modes()
                 << ", payload_len=" << request.auth_payload().length() << ")"
                 << dendl;
  // 记住选定方法，供追加认证及错误回复使用。
  auth_meta->auth_method = request.method();
  // 模式选择还受对端类型和所用认证方法限制。
  auth_meta->con_mode = messenger->auth_server->pick_con_mode(
    connection->get_peer_type(), auth_meta->auth_method,
    request.preferred_modes());
  // 找不到共同模式时返回不支持及可用方案。
  if (auth_meta->con_mode == CEPH_CON_MODE_UNKNOWN) {
    return _auth_bad_method(-EOPNOTSUPP);
  }
  // 首轮载荷以非追加方式交给服务端认证实现。
  return _handle_auth_request(request.auth_payload(), false);
}

// 将负错误码及本端允许的替代方案返回给客户端。
CtPtr ProtocolV2::_auth_bad_method(int r)
{
  // 只有失败结果才能构造拒绝帧。
  ceph_assert(r < 0);
  std::vector<uint32_t> allowed_methods;
  std::vector<uint32_t> allowed_modes;
  // 按对端类型列出允许的认证方法。
  messenger->auth_server->get_supported_auth_methods(
    connection->get_peer_type(), &allowed_methods);
  // 可用连接模式还取决于本次请求的方法。
  messenger->auth_server->get_supported_con_modes(
    connection->get_peer_type(), auth_meta->auth_method, &allowed_modes);
  ldout(cct, 1) << __func__ << " auth_method " << auth_meta->auth_method
		<< " r " << cpp_strerror(r)
		<< ", allowed_methods " << allowed_methods
		<< ", allowed_modes " << allowed_modes
		<< dendl;
  // 回复同时携带失败方法、原因及两个允许列表。
  auto bad_method = AuthBadMethodFrame::Encode(auth_meta->auth_method, r,
                                               allowed_methods, allowed_modes);
  // 写完继续等对端选择下一步。
  return WRITE(bad_method, "bad auth method", read_frame);
}

// 在连接锁外执行服务端认证，按后端结果决定本轮回复。
CtPtr ProtocolV2::_handle_auth_request(ceph::bufferlist& auth_payload, bool more)
{
  // 缺少服务端认证实现时不能继续验证。
  if (!messenger->auth_server) {
    return _fault();
  }
  ceph::bufferlist reply;
  // 保存元数据引用，避免解锁后认证上下文提前释放。
  auto am = auth_meta;
  connection->lock.unlock();
  // 用追加标志区分初始与后续输入，回复内容由认证后端填充。
  int r = messenger->auth_server->handle_auth_request(
    connection, am.get(),
    more, am->auth_method, auth_payload,
    &reply);
  // 重新持锁，检查认证执行期间连接是否被关闭。
  connection->lock.lock();
  // 首轮和追加请求都使用这里的结果分支。
  if (state != AUTH_ACCEPTING && state != AUTH_ACCEPTING_MORE) {
    ldout(cct, 1) << __func__
                  << " state changed while accept, it must be mark_down"
                  << dendl;
    ceph_assert(state == CLOSED);
    return _fault();
  }
  // 返回一表示验证完成，准备发送最终身份和选定模式。
  if (r == 1) {
    INTERCEPT(10);
    // 等待双方签名，普通消息入口仍然关闭。
    state = AUTH_ACCEPTING_SIGN;

    // 将对端全局身份、商定模式及最终认证答复一起发回。
    auto auth_done = AuthDoneFrame::Encode(connection->peer_global_id,
                                           auth_meta->con_mode,
                                           reply);
    // 完成帧按旧格式写完后才切换到新的流处理器。
    return WRITE(auth_done, "auth done", finish_auth);
  } else if (r == 0) {
    // 返回零表示需要更多凭据，下一轮只接收补充请求。
    state = AUTH_ACCEPTING_MORE;

    // 将后端生成的挑战发给客户端。
    auto more = AuthReplyMoreFrame::Encode(reply);
    return WRITE(more, "auth reply more", read_frame);
  } else if (r == -EBUSY) {
    // kick the client and maybe they'll come back later
    // 后端忙时结束本次尝试，让后续连接重新发起。
    return _fault();
  } else {
    // 其他负值连同支持的方案回给客户端。
    return _auth_bad_method(r);
  }
}

// 服务端写完认证答复后安装流处理器并签署收到的握手记录。
CtPtr ProtocolV2::finish_auth()
{
  ceph_assert(auth_meta);
  // TODO: having a possibility to check whether we're server or client could
  // allow reusing finish_auth().
  // 两端根据相同的帧修订版选择随机数格式。
  bool is_rev1 = HAVE_MSGR2_FEATURE(peer_supported_features, REVISION_1);
  // 安全模式下服务端交换收发方向，使本端发送使用对端接收的 nonce。
  session_stream_handlers = ceph::crypto::onwire::rxtx_t::create_handler_pair(
      cct, *auth_meta, /*new_nonce_format=*/is_rev1, /*crossed=*/true);

  // 对客户端发来的握手字节求签名，无会话密钥时用默认摘要。
  const auto sig = auth_meta->session_key.empty() ? sha256_digest_t() :
    auth_meta->session_key.hmac_sha256(cct, pre_auth.rxbuf);
  auto sig_frame = AuthSignatureFrame::Encode(sig);
  // 停止记录并释放已签署的接收缓冲，发送记录留到验签。
  pre_auth.enabled = false;
  pre_auth.rxbuf.clear();
  // 发出签名并等待对端的签名帧。
  return WRITE(sig_frame, "auth signature", read_frame);
}

// 将客户端追加的凭据送回同一认证过程。
CtPtr ProtocolV2::handle_auth_request_more(ceph::bufferlist &payload)
{
  ldout(cct, 20) << __func__
		 << " payload.length()=" << payload.length() << dendl;

  // 只有此前明确要求补充凭据才接受此类请求。
  if (state != AUTH_ACCEPTING_MORE) {
    lderr(cct) << __func__ << " not in auth accept more state!" << dendl;
    return _fault();
  }

  auto auth_more = AuthRequestMoreFrame::Decode(payload);
  // 追加标志为真，沿用首轮选定的方法和上下文。
  return _handle_auth_request(auth_more.auth_payload(), true);
}

// 双方用本端曾经发送的握手字节核验对端签名。
CtPtr ProtocolV2::handle_auth_signature(ceph::bufferlist &payload)
{
  ldout(cct, 20) << __func__
		 << " payload.length()=" << payload.length() << dendl;

  // 仅两个等待签名的阶段具备完整握手记录。
  if (state != AUTH_ACCEPTING_SIGN && state != AUTH_CONNECTING_SIGN) {
    lderr(cct) << __func__
               << " pre-auth verification signature seen in wrong state!"
               << dendl;
    return _fault();
  }

  // 解出对端针对其接收字节计算的签名。
  auto sig_frame = AuthSignatureFrame::Decode(payload);

  // 本地按相同规则计算发送记录的摘要。
  const auto actual_tx_sig = auth_meta->session_key.empty() ?
    sha256_digest_t() : auth_meta->session_key.hmac_sha256(cct, pre_auth.txbuf);
  // 签名不符即中止，无会话密钥时双方只比较默认摘要。
  if (sig_frame.signature() != actual_tx_sig) {
    ldout(cct, 2) << __func__ << " pre-auth signature mismatch"
                  << " actual_tx_sig=" << actual_tx_sig
                  << " sig_frame.signature()=" << sig_frame.signature()
                  << dendl;
    return _fault();
  } else {
    ldout(cct, 20) << __func__ << " pre-auth signature success"
                   << " sig_frame.signature()=" << sig_frame.signature()
                   << dendl;
    // 核对通过后不再需要保留握手发送缓冲。
    pre_auth.txbuf.clear();
  }

  // 接入侧转为等待压缩请求或会话身份。
  if (state == AUTH_ACCEPTING_SIGN) {
    // this happened on server side
    // 服务端等待客户端选择下一步，不主动发送身份。
    return finish_server_auth();
  } else if (state == AUTH_CONNECTING_SIGN) {
    // this happened at client side
    // 主动侧负责先发下一阶段的请求。
    return finish_client_auth();
  } else {
    ceph_abort("state corruption");
  }
}

// 接入侧验证客户端身份、目标地址和特性，再决定是否沿用已有连接。
CtPtr ProtocolV2::handle_client_ident(ceph::bufferlist &payload)
{
  ldout(cct, 20) << __func__
		 << " payload.length()=" << payload.length() << dendl;

  // 认证与可选压缩协商完成前不接受客户端身份。
  if (state != SESSION_ACCEPTING) {
    lderr(cct) << __func__ << " not in session accept state!" << dendl;
    return _fault();
  }

  // 解出客户端公布的地址、会话标识和消息特性。
  auto client_ident = ClientIdentFrame::Decode(payload);

  ldout(cct, 5) << __func__ << " received client identification:"
                << " addrs=" << client_ident.addrs()
		            << " target=" << client_ident.target_addr()
                << " gid=" << client_ident.gid()
                << " global_seq=" << client_ident.global_seq()
                << " features_supported=" << std::hex
                << client_ident.supported_features()
                << " features_required=" << client_ident.required_features()
                << " flags=" << client_ident.flags()
                << " cookie=" << client_ident.cookie() << std::dec << dendl;

  // 空地址集合或无效首地址都不能用来定位对端。
  if (client_ident.addrs().empty() ||
      client_ident.addrs().front() == entity_addr_t()) {
    ldout(cct,5) << __func__ << " oops, client_ident.addrs() is empty" << dendl;
    return _fault();  // a v2 peer should never do this
  }
  // 客户端声称的目标必须是本 Messenger 公布的地址之一。
  if (!messenger->get_myaddrs().contains(client_ident.target_addr())) {
    ldout(cct,5) << __func__ << " peer is trying to reach "
		 << client_ident.target_addr()
		 << " which is not us (" << messenger->get_myaddrs() << ")"
		 << dendl;
    return _fault();
  }

  // 保存完整地址集合，再推断以后主动连接该对端所用的目标。
  connection->set_peer_addrs(client_ident.addrs());
  connection->target_addr = connection->_infer_target_addr(client_ident.addrs());

  // 实体类型来自问候，实体编号由本次身份声明补齐。
  peer_name = entity_name_t(connection->get_peer_type(), client_ident.gid());
  connection->set_peer_id(client_ident.gid());

  // 留下客户端标识供区分同一会话与客户端重启。
  client_cookie = client_ident.cookie();

  // 从本地策略和二版协议要求中扣除客户端已支持的位。
  uint64_t feat_missing =
    (connection->policy.features_required | msgr2_required) &
    ~(uint64_t)client_ident.supported_features();
  // 仍有缺失时先回复具体缺口，不能向上层发布该连接。
  if (feat_missing) {
    ldout(cct, 1) << __func__ << " peer missing required features " << std::hex
                  << feat_missing << std::dec << dendl;
    auto ident_missing_features =
        IdentMissingFeaturesFrame::Encode(feat_missing);

    // 写完继续读控制帧，此路径没有调用单独的缺失特性写回调。
    return WRITE(ident_missing_features, "ident missing features", read_frame);
  }

  // 暂存共同支持的消息特性，后续注册或复用时采用。
  connection_features =
      client_ident.supported_features() & connection->policy.features_supported;

  // 记下新请求的全局序号，供与旧连接比较。
  peer_global_seq = client_ident.global_seq();

  // 不要求登记有损客户端的服务端跳过按地址查重。
  if (connection->policy.server &&
      connection->policy.lossy &&
      !connection->policy.register_lossy_clients) {
    // incoming lossy client, no need to register this connection
  } else {
    // Looks good so far, let's check if there is already an existing connection
    // to this peer.
    // 查连接表要进入 Messenger 的锁域，先释放当前连接锁。
    connection->lock.unlock();
    // 按对端完整地址集合获取带引用的已有连接。
    AsyncConnectionRef existing = messenger->lookup_conn(
      *connection->peer_addrs);

    // 不同协议版本不能共享二版会话状态。
    if (existing &&
	existing->protocol->proto_type != 2) {
      ldout(cct,1) << __func__ << " existing " << existing << " proto "
		   << existing->protocol.get() << " version is "
		   << existing->protocol->proto_type << ", marking down"
		   << dendl;
      // 关闭旧版本连接并按没有可复用对象继续。
      existing->mark_down();
      existing = nullptr;
    }

    connection->inject_delay();

    // 查表期间可能被关闭，重取锁后再检查接入阶段。
    connection->lock.lock();
    if (state != SESSION_ACCEPTING) {
      ldout(cct, 1) << __func__
		    << " state changed while accept, it must be mark_down"
		    << dendl;
      ceph_assert(state == CLOSED);
      return _fault();
    }

    // 找到同版本对象时先裁决重复建连或同时建连。
    if (existing) {
      return handle_existing_connection(existing);
    }
  }

  // if everything is OK reply with server identification
  // 无需复用时由当前对象注册并回复服务端身份。
  return send_server_ident();
}

// 在已有连接上核对恢复依据，决定能否让新套接字接管会话。
CtPtr ProtocolV2::handle_reconnect(ceph::bufferlist &payload)
{
  ldout(cct, 20) << __func__
		 << " payload.length()=" << payload.length() << dendl;

  // 重连请求也必须先走完当前套接字的认证协商。
  if (state != SESSION_ACCEPTING) {
    lderr(cct) << __func__ << " not in session accept state!" << dendl;
    return _fault();
  }

  // 取出对端地址、会话标识、全局序号、重连轮次及已收消息位置。
  auto reconnect = ReconnectFrame::Decode(payload);

  ldout(cct, 5) << __func__
                << " received reconnect:" 
                << " client_cookie=" << std::hex << reconnect.client_cookie()
                << " server_cookie=" << reconnect.server_cookie() << std::dec
                << " gs=" << reconnect.global_seq()
                << " cs=" << reconnect.connect_seq()
                << " ms=" << reconnect.msg_seq()
		            << dendl;

  // Should we check if one of the ident.addrs match connection->target_addr
  // as we do in ProtocolV1?
  // 先建立用于查表的对端地址集合并确定回连目标。
  connection->set_peer_addrs(reconnect.addrs());
  connection->target_addr = connection->_infer_target_addr(reconnect.addrs());
  // 暂存本次请求的对端全局序号，成功接管时移交旧对象。
  peer_global_seq = reconnect.global_seq();

  // 在当前连接锁外查询 Messenger，保留返回的连接引用。
  connection->lock.unlock();
  AsyncConnectionRef existing = messenger->lookup_conn(*connection->peer_addrs);

  // 旧版本连接无法解释本次恢复请求，先标记关闭。
  if (existing &&
      existing->protocol->proto_type != 2) {
    ldout(cct,1) << __func__ << " existing " << existing << " proto "
		 << existing->protocol.get() << " version is "
		 << existing->protocol->proto_type << ", marking down" << dendl;
    existing->mark_down();
    existing = nullptr;
  }

  connection->inject_delay();

  // 查表后重取连接锁，若已退出接入阶段则放弃结果。
  connection->lock.lock();
  if (state != SESSION_ACCEPTING) {
    ldout(cct, 1) << __func__
                  << " state changed while accept, it must be mark_down"
                  << dendl;
    ceph_assert(state == CLOSED);
    return _fault();
  }

  // 没有旧会话可验证时要求客户端完全重置。
  if (!existing) {
    // there is no existing connection therefore cannot reconnect to previous
    // session
    ldout(cct, 0) << __func__
                  << " no existing connection exists, reseting client" << dendl;
    // 完全重置标志要求对端放弃旧队列后重新交换身份。
    auto reset = ResetFrame::Encode(true);
    return WRITE(reset, "session reset", read_frame);
  }

  // 同时持有当前连接与旧连接的锁，稳定旧状态直到裁决完成。
  std::lock_guard<std::mutex> l(existing->lock);

  // 此前已排除异版本连接，转换失败意味着内部假设失效。
  ProtocolV2 *exproto = dynamic_cast<ProtocolV2 *>(existing->protocol.get());
  if (!exproto) {
    ldout(cct, 1) << __func__ << " existing=" << existing << dendl;
    ceph_assert(false);
  }

  // 查到的对象可能在取锁前关闭，此时也只能要求完全重置。
  if (exproto->state == CLOSED) {
    ldout(cct, 5) << __func__ << " existing " << existing
                  << " already closed. Reseting client" << dendl;
    auto reset = ResetFrame::Encode(true);
    return WRITE(reset, "session reset", read_frame);
  }

  // 另一条连接正在接管时，不允许并行替换同一个对象。
  if (exproto->replacing) {
    ldout(cct, 1) << __func__
                  << " existing racing replace happened while replacing."
                  << " existing=" << existing << dendl;
    // 返回旧对象已见的全局序号，让客户端更新后再试。
    auto retry = RetryGlobalFrame::Encode(exproto->peer_global_seq);
    return WRITE(retry, "session retry", read_frame);
  }

  // 客户端标识不同意味着不能直接延续当前记录的会话。
  if (exproto->client_cookie != reconnect.client_cookie()) {
    ldout(cct, 1) << __func__ << " existing=" << existing
                  << " client cookie mismatch, I must have reseted:"
                  << " cc=" << std::hex << exproto->client_cookie
                  << " rcc=" << reconnect.client_cookie()
                  << ", reseting client." << std::dec
                  << dendl;
    // 重置范围由本连接的重置检查策略决定。
    auto reset = ResetFrame::Encode(connection->policy.resetcheck);
    return WRITE(reset, "session reset", read_frame);
  } else if (exproto->server_cookie == 0) {
    // this happens when:
    //   - a connects to b
    //   - a sends client_ident
    //   - b gets client_ident, sends server_ident and sets cookie X
    //   - connection fault
    //   - b reconnects to a with cookie X, connect_seq=1
    //   - a has cookie==0
    ldout(cct, 1) << __func__ << " I was a client and didn't received the"
                  << " server_ident. Asking peer to resume session"
                  << " establishment" << dendl;
    // 旧对象尚无服务端标识，可能在身份回复抵达前断开。
    auto reset = ResetFrame::Encode(false);
    // 仅要求重新交换身份，允许保留待发消息。
    return WRITE(reset, "session reset", read_frame);
  }

  // 若旧对象已见更大的全局序号，先纠正跨连接的顺序。
  if (exproto->peer_global_seq > reconnect.global_seq()) {
    ldout(cct, 5) << __func__
                  << " stale global_seq: sgs=" << exproto->peer_global_seq
                  << " cgs=" << reconnect.global_seq()
                  << ", ask client to retry global" << dendl;
    // 回复已见值，下一次全局序号由客户端的 Messenger 分配。
    auto retry = RetryGlobalFrame::Encode(exproto->peer_global_seq);

    INTERCEPT(18);

    return WRITE(retry, "session retry", read_frame);
  }

  // 全局序号通过后再检查同一会话内的重连轮次。
  if (exproto->connect_seq > reconnect.connect_seq()) {
    ldout(cct, 5) << __func__
                  << " stale connect_seq scs=" << exproto->connect_seq
                  << " ccs=" << reconnect.connect_seq()
                  << " , ask client to retry" << dendl;
    // 回传旧对象的轮次，客户端需用更大轮次重试。
    auto retry = RetryFrame::Encode(exproto->connect_seq);
    return WRITE(retry, "session retry", read_frame);
  }

  // 轮次相同表示可能双方同时重连，需要统一裁决方向。
  if (exproto->connect_seq == reconnect.connect_seq()) {
    // reconnect race: both peers are sending reconnect messages
    // 对端地址更大且本端可主动连接时，保留原方向。
    if (existing->peer_addrs->msgr2_addr() >
            messenger->get_myaddrs().msgr2_addr() &&
        !existing->policy.server) {
      // the existing connection wins
      ldout(cct, 1)
          << __func__
          << " reconnect race detected, this connection loses to existing="
          << existing << dendl;

      // 通知当前来连方等待，避免双方反复抢占。
      auto wait = WaitFrame::Encode();
      return WRITE(wait, "wait", read_frame);
    } else {
      // this connection wins
      ldout(cct, 1) << __func__
                    << " reconnect race detected, replacing existing="
                    << existing << " socket by this connection's socket"
                    << dendl;
    }
  }

  ldout(cct, 1) << __func__ << " reconnect to existing=" << existing << dendl;

  // 当前套接字胜出，迁移完成后需要回复重连确认。
  reconnecting = true;

  // everything looks good
  // 在旧对象记录接受的轮次以及对端已经收到的消息位置。
  exproto->connect_seq = reconnect.connect_seq();
  exproto->message_seq = reconnect.msg_seq();

  // 让原连接对象接手新套接字，继续持有原队列。
  return reuse_connection(existing, exproto);
}

// 新身份命中已有连接时，区分重启、过时请求和双向建连竞争。
CtPtr ProtocolV2::handle_existing_connection(const AsyncConnectionRef& existing) {
  ldout(cct, 20) << __func__ << " existing=" << existing << dendl;

  // 锁住旧对象检查其握手进度，改用新对象前可提前释放。
  std::unique_lock<std::mutex> l(existing->lock);

  // 只允许已经过版本筛选的二版连接进入裁决。
  ProtocolV2 *exproto = dynamic_cast<ProtocolV2 *>(existing->protocol.get());
  if (!exproto) {
    ldout(cct, 1) << __func__ << " existing=" << existing << dendl;
    ceph_assert(false);
  }

  // 旧连接已经停止时无需迁移套接字。
  if (exproto->state == CLOSED) {
    ldout(cct, 1) << __func__ << " existing " << existing << " already closed."
                  << dendl;
    // 释放旧对象锁后由当前对象完成注册。
    l.unlock();
    return send_server_ident();
  }

  // 旧对象已有接管任务，当前请求只能等待。
  if (exproto->replacing) {
    ldout(cct, 1) << __func__
                  << " existing racing replace happened while replacing."
                  << " existing=" << existing << dendl;
    auto wait = WaitFrame::Encode();
    return WRITE(wait, "wait", read_frame);
  }
  // Detect a peer (client) restart and prefer the new connection.
  // Rationale:
  // - The client cookie is regenerated in send_client_ident() on client startup.
  // - If the existing connection (exproto) has a strictly higher peer_global_seq
  //   than the incoming one, the peer’s sequence appears to have reset on the new
  //   connection (exproto->peer_global_seq > peer_global_seq).
  // - Both sides present non-zero cookies and they differ, which strongly indicates
  //   a new client instance (exproto->client_cookie != client_cookie).
  // - We only do this when the existing connection is not in a benign terminal/idle
  //   state (READY or STANDBY); otherwise we might drop a healthy/idle connection.
  // Action:
  // Drop the existing connection in favor of the incoming one, then continue the
  // handshake on the new connection.
  // 全局序号回退且非零客户端标识变化时，仅在旧对象既未就绪也未待命时优先新连接。
  if (exproto->peer_global_seq > peer_global_seq &&
    exproto->client_cookie && client_cookie &&
    exproto->client_cookie != client_cookie &&
    exproto->state != READY && exproto->state != STANDBY) {
    ldout(cct, 1) << __func__ << " client has clearly restarted (ex_peer_global_seq="
                  << exproto->peer_global_seq << " > peer_global_seq=" << peer_global_seq
                  << " && cookie changed: client_cookie=" << client_cookie << " != ex_client_cookie="
                  << exproto->client_cookie << "), "
                  << "existing connection state is " << get_state_name(exproto->state)
                  << " (not READY or STANDBY), dropping existing_connection=" << existing
                  << " in favor of new_connection=" << connection << dendl;
    // 停止疑似上次客户端实例的连接并发出本地重置通知。
    existing->protocol->stop();
    existing->dispatch_queue->queue_reset(existing.get());
    // 释放旧连接锁后用新的连接对象继续握手。
    l.unlock();
    return send_server_ident();
  }

  // 排除上述重启情形后，更小的全局序号按过时请求处理。
  if (exproto->peer_global_seq > peer_global_seq) {
    ldout(cct, 1) << __func__ << " this is a stale connection, ex_peer_global_seq="
                  << exproto->peer_global_seq
                  << " > peer_global_seq=" << peer_global_seq
                  << ", stopping this connection." << dendl;
    // 这次停止的是新来连接，旧对象继续保留。
    stop();
    connection->dispatch_queue->queue_reset(connection);
    return nullptr;
  }

  // 有损旧连接没有可靠重发状态需要继承。
  if (existing->policy.lossy) {
    // existing connection can be thrown out in favor of this one
    ldout(cct, 1)
        << __func__ << " existing=" << existing
        << " is a lossy channel. Stopping existing in favor of this connection"
        << dendl;
    // 停止旧对象并通知重置，再以当前连接完成新会话。
    existing->protocol->stop();
    existing->dispatch_queue->queue_reset(existing.get());
    l.unlock();
    return send_server_ident();
  }

  // 已有双方标识但客户端标识变化时，按对端重置处理。
  if (exproto->server_cookie && exproto->client_cookie &&
      exproto->client_cookie != client_cookie) {
    // Found previous session
    // peer has reseted and we're going to reuse the existing connection
    // by replacing the communication socket
    ldout(cct, 1) << __func__ << " found previous session existing=" << existing
                  << ", ex_client_cookie=" << exproto->client_cookie
                  << "!= client_cookie=" << client_cookie
                  << ", peer must have reseted!" << dendl;
    // 只有策略要求检查重置时才清空旧会话并通知上层。
    if (connection->policy.resetcheck) {
      exproto->reset_session();
    }
    // 无论是否清空旧队列，都保留原连接对象并换入新套接字。
    return reuse_connection(existing, exproto);
  }

  // 相同标识允许接续中途断开的身份交换。
  if (exproto->client_cookie == client_cookie) {
    // session establishment interrupted between client_ident and server_ident,
    // continuing...
    ldout(cct, 1) << __func__ << " found previous session existing=" << existing
                  << ", continuing session establishment." << dendl;
    // 复用已有对象继续交换身份，仍要发送服务端身份回复。
    return reuse_connection(existing, exproto);
  }

  // 已就绪或待命的对象可直接作为新套接字的接收方。
  if (exproto->state == READY || exproto->state == STANDBY) {
    ldout(cct, 1) << __func__ << " existing=" << existing
                  << " is READY/STANDBY, lets reuse it" << dendl;
    return reuse_connection(existing, exproto);
  }

  // Looks like a connection race: server and client are both connecting to
  // each other at the same time.
  // 双方同时建连时，较小地址发起的连接胜出，纯服务端接受来连。
  if (connection->peer_addrs->msgr2_addr() <
          messenger->get_myaddrs().msgr2_addr() ||
      existing->policy.server) {
    // this connection wins
    ldout(cct, 1) << __func__
                  << " connection race detected, replacing existing="
                  << existing << " socket by this connection's socket" << dendl;
    // 来连获胜仍保留已有对象，以继承其待发消息。
    return reuse_connection(existing, exproto);
  } else {
    // the existing connection wins
    ldout(cct, 1)
        << __func__
        << " connection race detected, this connection loses to existing="
        << existing << dendl;
    // 另一方向胜出时对端地址应严格大于本地地址。
    ceph_assert(connection->peer_addrs->msgr2_addr() >
                messenger->get_myaddrs().msgr2_addr());

    // make sure we follow through with opening the existing
    // connection (if it isn't yet open) since we know the peer
    // has something to send to us.
    // 用保活请求推动已有连接的写路径，并通知新来一方等待。
    existing->send_keepalive();
    auto wait = WaitFrame::Encode();
    return WRITE(wait, "wait", read_frame);
  }
}

// 把新接入的套接字移给已有连接，分别在旧、新事件线程完成停用和启用。
CtPtr ProtocolV2::reuse_connection(const AsyncConnectionRef& existing,
                                   ProtocolV2 *exproto) {
  ldout(cct, 20) << __func__ << " existing=" << existing
                 << " reconnect=" << reconnecting << dendl;

  connection->inject_delay();

  // 调用者已锁住旧连接，再取其写锁，防止迁移时并发修改队列。
  std::lock_guard<std::mutex> l(existing->write_lock);

  // 先撤掉新套接字的读写监听，防止临时对象继续消费事件。
  connection->center->delete_file_event(connection->cs.fd(),
                                        EVENT_READABLE | EVENT_WRITABLE);

  if (existing->delay_state) {
    existing->delay_state->flush();
    ceph_assert(!connection->delay_state);
  }
  // 撤销旧连接未完成的帧和回调，按旧阶段归还接收额度。
  exproto->reset_recv_state();
  // 新套接字已完成认证，无需再次记录握手字节。
  exproto->pre_auth.enabled = false;

  // 重新交换身份时更新客户端资料，重连则沿用原会话的身份和特性。
  if (!reconnecting) {
    exproto->client_cookie = client_cookie;
    exproto->peer_name = peer_name;
    // 同步协议缓存与连接公开的消息特性。
    exproto->connection_features = connection_features;
    existing->set_features(connection_features);
    // 同时保留后续帧格式所依据的协议能力。
    exproto->peer_supported_features = peer_supported_features;
  }
  // 无论新建还是恢复，旧对象都应看到这次请求的全局序号。
  exproto->peer_global_seq = peer_global_seq;

  // 必须在新套接字所属线程移出套接字及流处理器。
  ceph_assert(connection->center->in_thread());
  // 暂存套接字和目标事件线程，防止停止临时对象时关闭它。
  auto temp_cs = std::move(connection->cs);
  EventCenter *new_center = connection->center;
  Worker *new_worker = connection->worker;
  // we can steal the session_stream_handlers under the assumption
  // this happens in the event center's thread as there should be
  // no user outside its boundaries (simlarly to e.g. outgoing_bl).
  // 移出已完成握手的收发处理器，随后由异步任务独占。
  auto temp_stream_handlers = std::move(session_stream_handlers);
  auto temp_compression_handlers = std::move(session_compression_handlers);
  // 将此次协商的认证与压缩元数据交给保留的协议对象。
  exproto->auth_meta = auth_meta;
  exproto->comp_meta = comp_meta;

  ldout(messenger->cct, 5) << __func__ << " stop myself to swap existing"
                           << dendl;

  // avoid _stop shutdown replacing socket
  // queue a reset on the new connection, which we're dumping for the old
  // 停止已经移走套接字的临时连接。
  stop();

  // 重置通知针对被舍弃的临时对象。
  connection->dispatch_queue->queue_reset(connection);

  // 暂停旧对象的普通写入，后续由就绪步骤重新唤醒。
  exproto->can_write = false;
  exproto->write_in_progress = false;
  // 记录应发送的回复种类，同时阻止其他接管请求。
  exproto->reconnecting = reconnecting;
  exproto->replacing = true;
  // 清除原套接字部分读取的偏移量。
  existing->state_offset = 0;
  // avoid previous thread modify event
  // 两个状态机暂时停在未激活状态，等待移交完成。
  exproto->state = NONE;
  existing->state = AsyncConnection::STATE_NONE;
  // Discard existing prefetch buffer in `recv_buf`
  // 丢弃旧预读位置，新套接字也不能有未随之迁移的预读数据。
  existing->recv_start = existing->recv_end = 0;
  // there shouldn't exist any buffer
  ceph_assert(connection->recv_start == connection->recv_end);

  // 两阶段任务都持有 existing，保证其拥有的协议对象可通过裸指针 exproto 访问。
  auto deactivate_existing = std::bind(
      [ existing,
        new_worker,
        new_center,
        exproto,
        // 按值捕获角色与帧格式，任务执行时临时对象可能已经释放。
        reconnecting=reconnecting,
        tx_is_rev1=tx_frame_asm.get_is_rev1(),
        rx_is_rev1=rx_frame_asm.get_is_rev1(),
        temp_stream_handlers=std::move(temp_stream_handlers),
        temp_compression_handlers=std::move(temp_compression_handlers)
      ](ConnectedSocket &cs) mutable {
        // we need to delete time event in original thread
        {
          // 在旧事件线程依次锁住连接和发送队列，重新检查迁移现场。
          std::lock_guard<std::mutex> l(existing->lock);
          existing->write_lock.lock();
          // 先把未确认消息放回队首，只有恢复旧会话才按对端接收进度裁剪。
          exproto->requeue_sent();
          // XXX: do we really need the locking for `outgoing_bl`? There is
          // a comment just above its definition saying "lockfree, only used
          // in own thread". I'm following lockfull schema just in the case.
          // From performance point of view it should be fine – this happens
          // far away from hot paths.
          // 清掉只适用于旧套接字的残留字节和可写监听标志。
          existing->outgoing_bl.clear();
          existing->open_write = false;
          // 接入新套接字已经推进过的双向流和压缩状态。
          exproto->session_stream_handlers = std::move(temp_stream_handlers);
          exproto->session_compression_handlers = std::move(temp_compression_handlers);
          // 新身份交换采用新帧修订版，恢复原会话则沿用原设置。
          if (!reconnecting) {
            exproto->tx_frame_asm.set_is_rev1(tx_is_rev1);
            exproto->rx_frame_asm.set_is_rev1(rx_is_rev1);
          }
          // 队列调整完成后释放写锁，连接锁仍保护套接字切换。
          existing->write_lock.unlock();
          // 只有仍处于迁移空档的对象才可接管套接字。
          if (exproto->state == NONE) {
            // 在旧线程撤销原套接字及其事件，再换入新的描述符。
            existing->shutdown_socket();
            existing->cs = std::move(cs);
            existing->blackholed = false;
            // 把连接的工作线程引用计数和统计归属一起转移。
            existing->worker->references--;
            new_worker->references++;
            existing->logger = new_worker->get_perf_counter();
            existing->labeled_logger = new_worker->get_labeled_perf_counter();
            // 更新工作线程与事件中心，后续事件投递到新归属。
            existing->worker = new_worker;
            existing->center = new_center;
            if (existing->delay_state)
              existing->delay_state->set_center(new_center);
          } else if (exproto->state == CLOSED) {
            // 若等待任务期间对象已经关闭，不能将其重新激活。
            auto back_to_close = std::bind(
                [](ConnectedSocket &cs) mutable { cs.close(); }, std::move(cs));
            // 把未接管的套接字送回所属线程关闭。
            new_center->submit_to(new_center->get_id(),
                                  std::move(back_to_close), true);
            return;
          } else {
            // 迁移期间只预期未激活或已关闭两种状态。
            ceph_abort();
          }
        }

        // Before changing existing->center, it may already exists some
        // events in existing->center's queue. Then if we mark down
        // `existing`, it will execute in another thread and clean up
        // connection. Previous event will result in segment fault
        // 第二阶段在新事件线程重新安装监听并完成接入握手。
        auto transfer_existing = [existing, exproto]() mutable {
          // 重新持有连接锁，覆盖两个任务之间可能发生的关闭。
          std::lock_guard<std::mutex> l(existing->lock);
          // 已关闭时跳过定时器和文件事件注册。
          if (exproto->state == CLOSED) return;
          ceph_assert(exproto->state == NONE);

          // 恢复接入阶段，使后续注册完成时的状态检查成立。
          exproto->state = SESSION_ACCEPTING;
          // we have called shutdown_socket above
          // 旧线程应已撤销原定时器。
          ceph_assert(existing->last_tick_id == 0);
          // restart timer since we are going to re-build connection
          // 从接管时重新计算本次握手的超时起点。
          existing->last_connect_started = ceph::coarse_mono_clock::now();
          // 以微秒为单位安排连接阶段的超时检查。
          existing->last_tick_id = existing->center->create_time_event(
            existing->connect_timeout_us, existing->tick_handler);
          // 套接字已建立，协议仍需写完会话回复才能开放发送。
          existing->state = AsyncConnection::STATE_CONNECTION_ESTABLISHED;
          // 在新中心重新监听可读事件，使用保留对象的读回调。
          existing->center->create_file_event(existing->cs.fd(), EVENT_READABLE,
                                              existing->read_handler);
          // 根据先前裁决选择新身份回复或重连确认。
          if (!exproto->reconnecting) {
            // 新建会话从保留对象的服务端身份发送步骤继续。
            exproto->run_continuation(exproto->send_server_ident());
          } else {
            // 重连需要先对齐双方接收进度。
            exproto->run_continuation(exproto->send_reconnect_ok());
          }
        };
        // 两个中心在同一线程时可直接执行第二阶段。
        if (existing->center->in_thread())
          transfer_existing();
        else
          // 跨线程时将激活工作交给新事件中心。
          existing->center->submit_to(existing->center->get_id(),
                                      std::move(transfer_existing), true);
      },
      std::move(temp_cs));

  // 先异步投递到旧中心，让当前持锁的接入流程退出。
  existing->center->submit_to(existing->center->get_id(),
                              std::move(deactivate_existing), true);
  // 临时连接的续体到此结束，后续工作由保留的对象执行。
  return nullptr;
}

// 接入侧注册新会话并将服务端身份发回客户端。
CtPtr ProtocolV2::send_server_ident() {
  ldout(cct, 20) << __func__ << dendl;

  // this is required for the case when this connection is being replaced
  // 以零为裁剪界限处理替换后可能存在的重发队列，不确认任何正序号。
  out_seq = discard_requeued_up_to(out_seq, 0);
  // 新会话重新记录对端的发送进度。
  in_seq = 0;

  // 可靠会话生成非零服务端标识，供对端日后请求恢复。
  if (!connection->policy.lossy) {
    server_cookie = ceph::util::generate_random_number<uint64_t>(1, -1ll);
  }

  uint64_t flags = 0;
  // 有损策略通过回复标志告知客户端。
  if (connection->policy.lossy) {
    flags = flags | CEPH_MSG_CONNECT_LOSSY;
  }

  // 为服务端身份声明分配本端全局序号。
  global_seq = messenger->get_global_seq();
  // 将本地地址、身份、支持及必需特性和会话标识组成回复。
  auto server_ident = ServerIdentFrame::Encode(
          messenger->get_myaddrs(),
          messenger->get_myname().num(),
          global_seq,
          connection->policy.features_supported,
          connection->policy.features_required | msgr2_required,
          flags,
          server_cookie);

  ldout(cct, 5) << __func__ << " sending identification:"
                << " addrs=" << messenger->get_myaddrs()
                << " gid=" << messenger->get_myname().num()
                << " global_seq=" << global_seq << " features_supported=" << std::hex
                << connection->policy.features_supported
                << " features_required="
		            << (connection->policy.features_required | msgr2_required)
                << " flags=" << flags
                << " cookie=" << server_cookie << std::dec << dendl;

  // 注册过程需要 Messenger 锁，先释放连接锁。
  connection->lock.unlock();
  // Because "replacing" will prevent other connections preempt this addr,
  // it's safe that here we don't acquire Connection's lock
  // 按策略登记匿名连接或按地址注册，地址已被其他有效对象占用时失败。
  ssize_t r = messenger->accept_conn(connection);

  connection->inject_delay();

  // 重新持锁后同时核实注册结果和当前握手阶段。
  connection->lock.lock();

  // 注册冲突时不能对外通知接入成功。
  if (r < 0) {
    ldout(cct, 1) << __func__ << " existing race replacing process for addr = "
                  << connection->peer_addrs->msgr2_addr()
                  << " just fail later one(this)" << dendl;
    connection->inject_delay();
    return _fault();
  }
  // 注册期间若已关闭或进入迁移，撤销刚才的登记。
  if (state != SESSION_ACCEPTING) {
    ldout(cct, 1) << __func__
                  << " state changed while accept_conn, it must be mark_down"
                  << dendl;
    ceph_assert(state == CLOSED || state == NONE);
    // 避免连接表保留已经失效的接入结果。
    messenger->unregister_conn(connection);
    connection->inject_delay();
    return _fault();
  }

  // 注册完成后向连接使用者发布共同支持的消息特性。
  connection->set_features(connection_features);

  // notify
  // 先排普通接入通知，再同步调用快速接入通知，此时回复还未写出。
  connection->dispatch_queue->queue_accept(connection);
  messenger->ms_deliver_handle_fast_accept(connection);

  INTERCEPT(12);

  // 服务端身份写完后由完成续体开放普通消息写入。
  return WRITE(server_ident, "server ident", server_ready);
}

// 服务端新建与重连的回复写完后共同进入正常收发。
CtPtr ProtocolV2::server_ready() {
  ldout(cct, 20) << __func__ << dendl;

  if (connection->delay_state) {
    ceph_assert(connection->delay_state->ready());
  }

  // 由就绪入口重设定时器并唤醒积压消息。
  return ready();
}

// 服务端恢复会话时交换双向接收位置并重新确认连接登记。
CtPtr ProtocolV2::send_reconnect_ok() {
  ldout(cct, 20) << __func__ << dendl;

  // 按客户端通告的位置删除本端已经送达的重发前缀。
  out_seq = discard_requeued_up_to(out_seq, message_seq);

  // 反方向把本端已收序号写入确认，供客户端裁剪自己的队列。
  uint64_t ms = in_seq;
  auto reconnect_ok = ReconnectOkFrame::Encode(ms);

  ldout(cct, 5) << __func__ << " sending reconnect_ok: msg_seq=" << ms << dendl;

  // 与新建会话一样，在连接锁外进入 Messenger 连接表。
  connection->lock.unlock();
  // Because "replacing" will prevent other connections preempt this addr,
  // it's safe that here we don't acquire Connection's lock
  // 同一对象可再次登记，若其他对象已占用地址则失败。
  ssize_t r = messenger->accept_conn(connection);

  connection->inject_delay();

  // 回到连接锁内确认本次登记仍然有效。
  connection->lock.lock();

  // 登记失败不能向对端承诺恢复成功。
  if (r < 0) {
    ldout(cct, 1) << __func__ << " existing race replacing process for addr = "
                  << connection->peer_addrs->msgr2_addr()
                  << " just fail later one(this)" << dendl;
    connection->inject_delay();
    return _fault();
  }
  // 即使登记成功，也要排除锁外发生的关闭或再次迁移。
  if (state != SESSION_ACCEPTING) {
    ldout(cct, 1) << __func__
                  << " state changed while accept_conn, it must be mark_down"
                  << dendl;
    ceph_assert(state == CLOSED || state == NONE);
    // 撤销失效登记后结束本轮恢复。
    messenger->unregister_conn(connection);
    connection->inject_delay();
    return _fault();
  }

  // notify
  // 排入接入事件并直接通知快速处理者，写入口仍待回复完成。
  connection->dispatch_queue->queue_accept(connection);
  messenger->ms_deliver_handle_fast_accept(connection);

  INTERCEPT(14);

  // 重连确认写完后复用服务端就绪入口。
  return WRITE(reconnect_ok, "reconnect ok", server_ready);
}


// 接入侧结合本地策略和客户端意愿决定压缩方式。
CtPtr ProtocolV2::handle_compression_request(ceph::bufferlist &payload) {
  // 必须在等待压缩请求时才能修改协商结果。
  if (state != COMPRESSION_ACCEPTING) {
    lderr(cct) << __func__ << " state changed!" << dendl;
    return _fault();
  }

  // 取出客户端是否启用压缩及其算法偏好。
  auto request = CompressionRequestFrame::Decode(payload);
  ldout(cct, 10) << __func__ << " CompressionRequestFrame(is_compress=" << request.is_compress()
		 << ", preferred_methods=" << request.preferred_methods() << ")" << dendl;

  const int peer_type = connection->get_peer_type();
  // 按对端类型和已协商的安全模式检查本地压缩策略。
  if (Compressor::CompressionMode mode = messenger->comp_registry.get_mode(
        peer_type, auth_meta->is_mode_secure());
      mode != Compressor::COMP_NONE && request.is_compress()) {
    // 双方都愿意压缩时才从偏好列表选择共同算法。
    comp_meta.con_method = messenger->comp_registry.pick_method(peer_type, request.preferred_methods());
    ldout(cct, 10) << __func__ << " Compressor(pick_method=" 
                   << Compressor::get_comp_alg_name(comp_meta.get_method())
                   << ")" << dendl;
    // 找到可用算法后才采用本地压缩模式。
    if (comp_meta.con_method != Compressor::COMP_ALG_NONE) {
      comp_meta.con_mode = mode;
    }
  } else {
    // 任一方不启用压缩时明确回复无算法。
    comp_meta.con_method = Compressor::COMP_ALG_NONE;
  }
  
  // 回复最终启用状态和选定算法。
  auto response = CompressionDoneFrame::Encode(comp_meta.is_compress(), comp_meta.get_method());

  INTERCEPT(20);
  // 先按原格式发完协商回复，再安装压缩处理器。
  return WRITE(response, "compression done", finish_compression);
}

// 服务端在压缩回复写完后切换收发处理器。
CtPtr ProtocolV2::finish_compression() {
  // TODO: having a possibility to check whether we're server or client could
  // allow reusing finish_compression().
  
  // 压缩未启用或压缩器创建失败时收发处理器均为空，仍继续会话协商。
  session_compression_handlers = ceph::compression::onwire::rxtx_t::create_handler_pair(
    cct, comp_meta, messenger->comp_registry.get_min_compression_size(connection->get_peer_type()));

  // 此后才允许客户端提交新身份或重连请求。
  state = SESSION_ACCEPTING;
  return CONTINUE(read_frame);
}
