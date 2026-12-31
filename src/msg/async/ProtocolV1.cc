// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "ProtocolV1.h"

#include "common/errno.h"

#include "AsyncConnection.h"
#include "AsyncMessenger.h"
#include "common/EventTrace.h"
#include "include/random.h"
#include "auth/AuthClient.h"
#include "auth/AuthServer.h"
#include "auth/AuthSessionHandler.h"

#define dout_subsys ceph_subsys_ms
#undef dout_prefix
#define dout_prefix _conn_prefix(_dout)
std::ostream &ProtocolV1::_conn_prefix(std::ostream *_dout) {
  return *_dout << "--1- " << messenger->get_myaddrs() << " >> "
                << *connection->peer_addrs
		<< " conn("
                << connection << " " << this
                << " :" << connection->port << " s=" << get_state_name(state)
                << " pgs=" << peer_global_seq << " gs=" << global_seq
                << " cs=" << connect_seq << " l=" << connection->policy.lossy << ").";
}

#define WRITE(B, C) write(CONTINUATION(C), B)

#define READ(L, C) read(CONTINUATION(C), L)

#define READB(L, B, C) read(CONTINUATION(C), L, B)

// Constant to limit starting sequence number to 2^31.  Nothing special about
// it, just a big number.  PLR
#define SEQ_MASK 0x7fffffff

// 仅对总长不超过 256 字节的多片段正文做合并复制。
const int ASYNC_COALESCE_THRESHOLD = 256;

using namespace std;

// 按数据偏移的页内部分安排接收区，让跨页数据的下一段从页界开始。
static void alloc_aligned_buffer(ceph::buffer::list &data, unsigned len, unsigned off) {
  // create a buffer to read into that matches the data alignment
  unsigned alloc_len = 0;
  unsigned left = len;
  unsigned head = 0;
  // 起点不在页界时先留一页，首段最多填到这页末尾。
  if (off & ~CEPH_PAGE_MASK) {
    // head
    alloc_len += CEPH_PAGE_SIZE;
    // 短消息可能连第一页剩余空间都填不满，首段不能超过正文长度。
    head = std::min<uint64_t>(CEPH_PAGE_SIZE - (off & ~CEPH_PAGE_MASK), left);
    left -= head;
  }
  // 后续各页只需容纳首段以外的字节。
  alloc_len += left;
  ceph::bufferptr ptr(ceph::buffer::create_small_page_aligned(alloc_len));
  // 把首段靠齐页尾，整条数据都在首段时也按实际长度回退。
  if (head) ptr.set_offset(CEPH_PAGE_SIZE - head);
  // 将底层存储交给缓冲链，异步读期间由它保持有效。
  data.push_back(std::move(ptr));
}

/**
 * Protocol V1
 **/

// 将所属异步连接和协议号一交给基类，替换连接时据此识别协议。
ProtocolV1::ProtocolV1(AsyncConnection *connection)
    : Protocol(1, connection)
{
  ldout(cct, 5) << "con" << dendl;
}

// 析构前应已释放排队和等待确认的消息引用。
ProtocolV1::~ProtocolV1()
{
  ldout(cct, 5) << "des" << dendl;
  ceph_assert(out_q.empty());
  ceph_assert(sent.empty());
}

// 主动建连先初始化本轮握手，实际首包由读事件启动。
void ProtocolV1::connect() {
  this->state = START_CONNECT;

  // reset connect state variables
  // 清掉上轮认证数据和握手结构，保留跨重连的消息序号。
  authorizer_buf.clear();
  connect_msg = {};
  connect_reply = {};

  // 向本地信使领取跨连接比较新旧的全局序号。
  global_seq = messenger->get_global_seq();
}

// 被动端从服务端标识开始，后续由同一读事件入口推进。
void ProtocolV1::accept() { this->state = START_ACCEPT; }

// 以协议是否放行普通消息写入判断就绪，套接字接通还不够。
bool ProtocolV1::is_connected() {
  return can_write.load() == WriteStatus::CANWRITE;
}

// 请求排空后关闭，由连接的写事件收尾检查待发和待确认队列。
void ProtocolV1::shutdown() {
  // 与入队和确认回收共用写锁，避免漏掉最后一次唤醒。
  std::lock_guard<std::mutex> l(connection->write_lock);
  // 已终止的连接无需再安排写事件。
  if (can_write.load() == WriteStatus::CLOSED)
    return;
  // 标记后收到的普通消息会在读完帧尾时丢弃。
  shutting_down = true;
  // trigger write_event to send remaining messages or finalize shutdown
  connection->center->dispatch_event_external(connection->write_handler);
}

// 调用者持写锁单独检查可靠发送中仍等确认的消息。
bool ProtocolV1::sent_queue_empty() const {
  /* must hold write_lock */
  return sent.empty();
}

// 强制停止会丢弃积压消息，重复调用直接返回。
void ProtocolV1::stop() {
  ldout(cct, 20) << __func__ << dendl;
  if (state == CLOSED) {
    return;
  }

  // 先催交延迟消息，再由连接清理仍在分派队列中的条目。
  if (connection->delay_state) connection->delay_state->flush();

  ldout(cct, 2) << __func__ << dendl;
  // 持写锁阻止发送方在清队列与发布关闭状态之间插入消息。
  std::lock_guard<std::mutex> l(connection->write_lock);

  // 按当前读取阶段归还配额并撤销未完成的读写。
  reset_recv_state();
  // 放弃待发和未确认消息，此路径不安排重发。
  discard_out_queue();

  // 注销连接并把剩余清理交给事件中心。
  connection->_stop();

  // 分别封住发送入口和协议状态机。
  can_write = WriteStatus::CLOSED;
  state = CLOSED;
}

// 根据会话是否可保留、是否有积压以及故障阶段决定停止、待命或重连。
void ProtocolV1::fault() {
  ldout(cct, 20) << __func__ << dendl;

  // 已关闭或暂时脱离事件循环的连接不再由这次故障驱动。
  if (state == CLOSED || state == NONE) {
    ldout(cct, 10) << __func__ << " connection is already closed" << dendl;
    return;
  }

  // 有损连接仅在两个起始建连状态保留重试机会。
  if (connection->policy.lossy && state != START_CONNECT &&
      state != CONNECTING) {
    ldout(cct, 1) << __func__ << " on lossy channel, failing" << dendl;
    stop();
    // 停止后通过分派队列通知本地连接重置。
    connection->dispatch_queue->queue_reset(connection);
    return;
  }

  // 在写锁内禁止继续出队，使未确认消息能整体移回队首。
  connection->write_lock.lock();
  can_write = WriteStatus::NOWRITE;
  is_reset_from_peer = false;

  // requeue sent items
  // 先恢复重发队列，再判断是否还有发送需求。
  requeue_sent();

  // 正在关闭，或首次接入尚早、无积压且未替换旧连接时，直接收尾。
  if (shutting_down || (!once_ready && out_q.empty() && state >= START_ACCEPT &&
      state <= ACCEPTING_WAIT_CONNECT_MSG_AUTH && !replacing)) {
    ldout(cct, 10) << __func__ << " shutting down or with nothing to send and in the half "
                   << "accept state just closed" << dendl;
    // 停止路径自己要取写锁，先释放以免重复加锁。
    connection->write_lock.unlock();
    stop();
    connection->dispatch_queue->queue_reset(connection);
    return;
  }
  // 退出替换流程，后续握手重新判断是否存在旧会话。
  replacing = false;

  // 关闭故障套接字并清理预读和残留输出字节。
  connection->fault();

  // 回收当前半帧占用的额度，下一条流从握手重新解析。
  reset_recv_state();

  // 允许待命且无消息或保活需求时暂停，收到竞争等待指令则仍要定时重试。
  if (connection->policy.standby && out_q.empty() && !keepalive &&
      state != WAIT) {
    ldout(cct, 10) << __func__ << " with nothing to send, going to standby"
                   << dendl;
    state = STANDBY;
    connection->write_lock.unlock();
    return;
  }

  // 完成队列判断后释放写锁，后续只安排连接状态和事件。
  connection->write_lock.unlock();

  // 主动握手期间失败或对端要求等待时采用定时退避。
  if ((state >= START_CONNECT && state <= CONNECTING_SEND_CONNECT_MSG) ||
      state == WAIT) {
    // backoff!
    // 竞争失败直接等到退避上限，给另一方向的连接留出时间。
    if (state == WAIT) {
      backoff.set_from_double(cct->_conf->ms_max_backoff);
    // 首次失败使用配置的初始秒数，此后每次翻倍并封顶。
    } else if (backoff == utime_t()) {
      backoff.set_from_double(cct->_conf->ms_initial_backoff);
    } else {
      backoff += backoff;
      if (backoff > cct->_conf->ms_max_backoff)
        backoff.set_from_double(cct->_conf->ms_max_backoff);
    }

    // 新尝试更新全局序号，同时复位协议和底层连接的入口。
    global_seq = messenger->get_global_seq();
    state = START_CONNECT;
    connection->state = AsyncConnection::STATE_CONNECTING;
    ldout(cct, 10) << __func__ << " waiting " << backoff << dendl;
    // woke up again;
    // 将纳秒换算为微秒，并保存定时器编号供关闭套接字时取消。
    connection->register_time_events.insert(
        connection->center->create_time_event(backoff.to_nsec() / 1000,
                                              connection->wakeup_handler));
  } else {
    // policy maybe empty when state is in accept
    // 服务端策略等待对端重新接入，不主动拨号。
    if (connection->policy.server) {
      ldout(cct, 0) << __func__ << " server, going to standby" << dendl;
      state = STANDBY;
    } else {
      ldout(cct, 0) << __func__ << " initiating reconnect" << dendl;
      // 主动恢复旧会话时提高连接序号，让对端识别较新的尝试。
      connect_seq++;
      global_seq = messenger->get_global_seq();
      state = START_CONNECT;
      connection->state = AsyncConnection::STATE_CONNECTING;
    }
    // 清掉旧退避并投递读事件，无需等下一次套接字通知。
    backoff = utime_t();
    connection->center->dispatch_event_external(connection->read_handler);
  }
}

// 接管消息并按优先级排队，返回时可能尚未握手或写出任何字节。
void ProtocolV1::send_message(MessageRef&& m) {
  ceph::buffer::list bl;
  // 锁外保存特性快照，编码期间连接可能重新协商。
  uint64_t f = connection->get_features();

  // TODO: Currently not all messages supports reencode like MOSDMap, so here
  // only let fast dispatch support messages prepare message
  // 这里只用快速分派能力筛选可提前编码的消息。
  bool can_fast_prepare = messenger->ms_can_fast_dispatch(*m);
  bool is_prepared = false;
  // 尚无协商特性时把编码推迟到实际出队。
  if (can_fast_prepare && f) {
    prepare_send_message(f, m, bl);
    is_prepared = true;
  }

  // 与故障回排和写线程出队串行，重新核对锁外编码的前提。
  std::lock_guard<std::mutex> l(connection->write_lock);
  // "features" changes will change the payload encoding
  if (can_fast_prepare &&
      (can_write == WriteStatus::NOWRITE || connection->get_features() != f)) {
    // ensure the correctness of message encoding
    // 清空旧字节和载荷，写线程还会按缓冲长度判断是否重编。
    bl.clear();
    m->clear_payload();
    ldout(cct, 5) << __func__ << " clear encoded buffer previous " << f
                  << " != " << connection->get_features() << dendl;
  }
  // 终止后不再接收入队，尚未就绪的连接则可暂存消息。
  if (can_write == WriteStatus::CLOSED) {
    ldout(cct, 10) << __func__ << " connection closed."
                   << " Drop message " << m << dendl;
  } else {
    ldout(cct, 15) << __func__ << " inline write is denied, reschedule m=" << *m << dendl;
    // 从进入优先级队列起计算等待时间。
    m->queue_start = ceph::mono_clock::now();
    m->trace.event("async enqueueing message");
    // 将正文和消息引用一起移到同优先级队尾。
    out_q[m->get_priority()].emplace_back(out_q_entry_t{std::move(bl), std::move(m), is_prepared});
    // 替换期间等新事件中心接管，已有写任务时合并唤醒。
    if (can_write != WriteStatus::REPLACING && !write_in_progress) {
      write_in_progress = true;
      // 交给所属事件中心执行，调用线程不直接写套接字。
      connection->center->dispatch_event_external(connection->write_handler);
    }
  }
}

// 按特性编码三段正文，待确定发送次序后再生成最终头部。
void ProtocolV1::prepare_send_message(uint64_t features, const MessageRef& m,
                                      ceph::buffer::list &bl) {
  ldout(cct, 20) << __func__ << " m " << *m << dendl;

  // associate message with Connection (for benefit of encode_payload)
  ldout(cct, 20) << __func__ << (m->empty_payload() ? " encoding features " : " half-reencoding features ")
		 << features << " " << m  << " " << *m << dendl;

  // encode and copy out of *m
  // in write_message we update header.seq and need recalc crc
  // so skip calc header in encode function.
  // 先跳过头部校验，避免填入发送序号后重复计算。
  m->encode(features, messenger->crcflags, true);

  // 按接收端读取顺序拼接前段、中段和数据段。
  bl.append(m->get_payload());
  bl.append(m->get_middle());
  bl.append(m->get_data());
}

// 在写锁下合并保活请求，由写事件选择对端支持的格式。
void ProtocolV1::send_keepalive() {
  ldout(cct, 10) << __func__ << dendl;
  std::lock_guard<std::mutex> l(connection->write_lock);
  // 关闭后不再向事件中心追加保活任务。
  if (can_write != WriteStatus::CLOSED) {
    keepalive = true;
    connection->center->dispatch_event_external(connection->write_handler);
  }
}

// 从连接事件启动握手、等待新标签，或重试上次未取得的额度。
void ProtocolV1::read_event() {
  ldout(cct, 20) << __func__ << dendl;
  switch (state) {
    // 主动和被动两端分别发送各自的协议标识。
    case START_CONNECT:
      CONTINUATION_RUN(CONTINUATION(send_client_banner));
      break;
    case START_ACCEPT:
      CONTINUATION_RUN(CONTINUATION(send_server_banner));
      break;
    // 已就绪时从下一个单字节标签开始解析。
    case OPENED:
      CONTINUATION_RUN(CONTINUATION(wait_message));
      break;
    // 按停留的阶段重试，前面已取得的额度不重复申请。
    case THROTTLE_MESSAGE:
      CONTINUATION_RUN(CONTINUATION(throttle_message));
      break;
    case THROTTLE_BYTES:
      CONTINUATION_RUN(CONTINUATION(throttle_bytes));
      break;
    case THROTTLE_DISPATCH_QUEUE:
      CONTINUATION_RUN(CONTINUATION(throttle_dispatch_queue));
      break;
    // 其余读写阶段由连接保存的完成回调续接。
    default:
      break;
  }
}

// 在事件线程先排空残留字节，再按优先级发消息并合并接收确认。
void ProtocolV1::write_event() {
  ldout(cct, 10) << __func__ << dendl;
  ssize_t r = 0;

  // 与提交者共用写锁，读取写许可和队列时避免同故障回排交错。
  connection->write_lock.lock();
  if (can_write == WriteStatus::CANWRITE) {
    // 将合并的保活请求追加到输出链后清除标志。
    if (keepalive) {
      append_keepalive_or_ack();
      keepalive = false;
    }

    auto start = ceph::mono_clock::now();
    bool more;
    // 每轮先续写上一帧，避免部分写出时继续堆积新帧。
    do {
      if (connection->is_queued()) {
	// 负值表示失败，正值表示仍有字节等待套接字可写。
	if (r = connection->_try_send(); r!= 0) {
	  // either fails to send or not all queued buffer is sent
	  break;
	}
      }

      // 取最高优先级的队首，空引用表示本轮已无消息。
      const out_q_entry_t out_entry = _get_next_outgoing();
      auto& m = out_entry.m;
      ceph::buffer::list data = out_entry.bl;

      if (!m) {
        break;
      }

      // 可靠模式在尝试写出前就留存引用，部分写失败也能重排。
      if (!connection->policy.lossy) {
        // put on sent list
        sent.push_back(m);
      }
      // 用当前积压情况提示底层后面是否还有数据。
      more = !out_q.empty();
      // 编码和发送期间允许其他线程入队，当前条目由局部引用保活。
      connection->write_lock.unlock();

      // send_message or requeue messages may not encode message
      // 缓冲为空或未准备好时使用当前连接特性重新编码。
      if (!data.length() || !out_entry.is_prepared) {
        prepare_send_message(connection->get_features(), m, data);
      }

      if (m->queue_start != ceph::mono_time()) {
        connection->logger->tinc(l_msgr_send_messages_queue_lat,
				 ceph::mono_clock::now() - m->queue_start);
      }

      // 分配序号、封装整帧并尝试发送，返回值描述本地剩余字节或错误。
      r = write_message(m, data, more);

      // 重新持锁后才能继续出队，并在下一轮前复查写许可。
      connection->write_lock.lock();
      if (r == 0) {
        ;
      } else if (r < 0) {
        ldout(cct, 1) << __func__ << " send msg failed" << dendl;
        break;
      // 部分写交给可写事件续传，当前循环停止取新消息。
      } else if (r > 0) {
	// Outbound message in-progress, thread will be re-awoken
	// when the outbound socket is writeable again
	break;
      }
    } while (can_write == WriteStatus::CANWRITE);
    // 允许后续入队者再次投递写任务。
    write_in_progress = false;
    connection->write_lock.unlock();

    // if r > 0 mean data still lefted, so no need _try_send.
    // 仅在此前输出已排空时追加确认，避免对阻塞的套接字立即重试。
    if (r == 0) {
      // 记录本批待确认条数，线上只传最高已接收序号。
      uint64_t left = ack_left;
      if (left) {
        ceph_le64 s;
        s = in_seq;
        connection->outgoing_bl.append(CEPH_MSGR_TAG_ACK);
        connection->outgoing_bl.append((char *)&s, sizeof(s));
        ldout(cct, 10) << __func__ << " try send msg ack, acked " << left
                       << " messages" << dendl;
        // 只扣本次快照中的条数，保留后来增加的确认需求。
        ack_left -= left;
        left = ack_left;
        // 用剩余确认需求提示底层是否还会继续写。
        r = connection->_try_send(left);
      // 没有确认帧时也尝试推进积压输出。
      } else if (is_queued()) {
        r = connection->_try_send();
      }
    }

    connection->logger->tinc(l_msgr_running_send_time,
                             ceph::mono_clock::now() - start);
    if (r < 0) {
      ldout(cct, 1) << __func__ << " send msg failed" << dendl;
      // 在释放写锁后取得连接锁，故障路径还会按此顺序取写锁。
      connection->lock.lock();
      fault();
      connection->lock.unlock();
      return;
    }
  } else {
    // 不可写时先撤销任务标记，再按连接锁、写锁的顺序复查状态。
    write_in_progress = false;
    connection->write_lock.unlock();
    connection->lock.lock();
    connection->write_lock.lock();
    // 待命的主动端有积压时重新拨号，服务端仍等对端接入。
    if (state == STANDBY && !connection->policy.server && is_queued()) {
      ldout(cct, 10) << __func__ << " policy.server is false" << dendl;
      connection->_connect();
    // 套接字已存在且阶段允许时仍可推进握手输出。
    } else if (connection->cs && state != NONE && state != CLOSED &&
               state != START_CONNECT) {
      r = connection->_try_send();
      if (r < 0) {
        ldout(cct, 1) << __func__ << " send outcoming bl failed" << dendl;
        // 先放开写锁，让故障路径自行冻结和回排发送队列。
        connection->write_lock.unlock();
        fault();
        connection->lock.unlock();
        return;
      }
    }
    connection->write_lock.unlock();
    connection->lock.unlock();
  }
}

// 同时检查待编码消息和待写字节，已发待确认项由另一接口检查。
bool ProtocolV1::is_queued() {
  return !out_q.empty() || connection->is_queued();
}

void ProtocolV1::dump(Formatter* f) {
  f->open_object_section("v1");
  f->dump_string("state", get_state_name(state));
  f->dump_unsigned("connect_seq", connect_seq);
  f->dump_unsigned("peer_global_seq", peer_global_seq);
  if (auth_meta) {
    f->dump_string("con_mode", ceph_con_mode_name(auth_meta->con_mode));
  }
  f->close_section();  // v1
}

// 从给定节点连续运行到返回空指针，异步等待期间不继续调用。
void ProtocolV1::run_continuation(CtPtr pcontinuation) {
  if (pcontinuation) {
    CONTINUATION_RUN(*pcontinuation);
  }
}

// 读取指定字节数，按底层是否挂起决定由当前循环还是完成回调继续。
CtPtr ProtocolV1::read(CONTINUATION_RX_TYPE<ProtocolV1> &next,
                       int len, char *buffer) {
  // 未指定目标时借用协议的固定缓冲，下一次读取可能覆盖它。
  if (!buffer) {
    /* FIXME: why not len = sizeof temp_buffer??? */
    buffer = temp_buffer.data();
  }
  // 未读满时连接保存目标和回调，补齐后再将结果传给节点。
  ssize_t r = connection->read(len, buffer,
                               [&next, this](char *buffer, int r) {
                                 next.setParams(buffer, r);
                                 CONTINUATION_RUN(next);
                               });
  // 立即完成或出错都交给同一处理函数，由它判断负值。
  if (r <= 0) {
    next.setParams(buffer, r);
    return &next;
  }

  // 正值表示还需等待数据，结束本轮调用以免重复推进。
  return nullptr;
}

// 把握手字节移交连接，等本地输出排空后再进入下一步。
CtPtr ProtocolV1::write(CONTINUATION_TX_TYPE<ProtocolV1> &next,
                        ceph::buffer::list &buffer) {
  // 部分写时连接保存此回调，后续可写事件排空后恢复执行。
  ssize_t r = connection->write(buffer, [&next, this](int r) {
    next.setParams(r);
    CONTINUATION_RUN(next);
  });
  // 零或负值无需等待回调，直接返回带结果的节点。
  if (r <= 0) {
    next.setParams(r);
    return &next;
  }

  return nullptr;
}

// 双方握手收尾共用此入口，切换超时策略并放行消息收发。
CtPtr ProtocolV1::ready() {
  ldout(cct, 25) << __func__ << dendl;

  // make sure no pending tick timer
  // 取消建连阶段的定时检查，避免旧超时作用于已就绪连接。
  if (connection->last_tick_id) {
    connection->center->delete_time_event(connection->last_tick_id);
  }
  // 按微秒设置活动超时检查。
  connection->last_tick_id = connection->center->create_time_event(
      connection->inactive_timeout_us, connection->tick_handler);

  // 在写锁内一起发布写许可并检查握手期间的积压，避免漏唤醒。
  connection->write_lock.lock();
  can_write = WriteStatus::CANWRITE;
  if (is_queued()) {
    connection->center->dispatch_event_external(connection->write_handler);
  }
  connection->write_lock.unlock();
  // 按连接配置准备延迟分派，再开始读标签。
  connection->maybe_start_delay_thread();

  state = OPENED;
  return wait_message();
}

// 每次返回帧边界都复查状态，替换后不能沿旧流继续读。
CtPtr ProtocolV1::wait_message() {
  if (state != OPENED) {  // must have changed due to a replace
    return nullptr;
  }

  ldout(cct, 20) << __func__ << dendl;

  // 先取一个字节决定后续是控制字段还是消息头。
  return READ(sizeof(char), handle_message);
}

// 按标签选择读取长度，读失败或未知标签都终止本轮解析并走故障路径。
CtPtr ProtocolV1::handle_message(char *buffer, int r) {
  ldout(cct, 20) << __func__ << " r=" << r << dendl;

  if (r < 0) {
    ldout(cct, 1) << __func__ << " read tag failed" << dendl;
    return _fault();
  }

  char tag = buffer[0];
  ldout(cct, 20) << __func__ << " process tag " << (int)tag << dendl;

  // 旧式保活只更新本地接收时间，无需回显。
  if (tag == CEPH_MSGR_TAG_KEEPALIVE) {
    ldout(cct, 20) << __func__ << " got KEEPALIVE" << dendl;
    connection->set_last_keepalive(ceph_clock_now());
  // 新式保活及其应答各携带一个时间戳。
  } else if (tag == CEPH_MSGR_TAG_KEEPALIVE2) {
    return READ(sizeof(ceph_timespec), handle_keepalive2);
  } else if (tag == CEPH_MSGR_TAG_KEEPALIVE2_ACK) {
    return READ(sizeof(ceph_timespec), handle_keepalive2_ack);
  // 累计确认只跟一个小端序的 64 位消息序号。
  } else if (tag == CEPH_MSGR_TAG_ACK) {
    return READ(sizeof(ceph_le64), handle_tag_ack);
  // 从收到消息标签时起计时，包含后续限流等待。
  } else if (tag == CEPH_MSGR_TAG_MSG) {
    recv_stamp = ceph_clock_now();
    ldout(cct, 20) << __func__ << " begin MSG" << dendl;
    return READ(sizeof(ceph_msg_header), handle_message_header);
  // 对端显式关闭时直接停止本连接。
  } else if (tag == CEPH_MSGR_TAG_CLOSE) {
    ldout(cct, 20) << __func__ << " got CLOSE" << dendl;
    stop();
  } else {
    ldout(cct, 0) << __func__ << " bad tag " << (int)tag << dendl;
    return _fault();
  }
  return nullptr;
}

// 读齐对端探测时间后将它原样回显，读取失败则放弃本帧。
CtPtr ProtocolV1::handle_keepalive2(char *buffer, int r) {
  ldout(cct, 20) << __func__ << " r=" << r << dendl;

  if (r < 0) {
    ldout(cct, 1) << __func__ << " read keeplive timespec failed" << dendl;
    return _fault();
  }

  ldout(cct, 30) << __func__ << " got KEEPALIVE2 tag ..." << dendl;

  ceph_timespec *t;
  t = (ceph_timespec *)buffer;
  utime_t kp_t = utime_t(*t);
  // 在写锁内把应答标签和时间戳一起追加到输出链。
  connection->write_lock.lock();
  append_keepalive_or_ack(true, &kp_t);
  connection->write_lock.unlock();

  ldout(cct, 20) << __func__ << " got KEEPALIVE2 " << kp_t << dendl;
  // 本地活跃时间使用接收方时钟，与回显值分开记录。
  connection->set_last_keepalive(ceph_clock_now());

  // 协议仍可写时投递事件发送应答。
  if (is_connected()) {
    connection->center->dispatch_event_external(connection->write_handler);
  }

  return CONTINUE(wait_message);
}

// 按应答标志和协商特性组装保活帧，实际写出留给写事件。
void ProtocolV1::append_keepalive_or_ack(bool ack, utime_t *tp) {
  ldout(cct, 10) << __func__ << dendl;
  if (ack) {
    // 应答必须带原请求时间，不能换成本地当前时间。
    ceph_assert(tp);
    struct ceph_timespec ts;
    tp->encode_timeval(&ts);
    connection->outgoing_bl.append(CEPH_MSGR_TAG_KEEPALIVE2_ACK);
    connection->outgoing_bl.append((char *)&ts, sizeof(ts));
  // 主动探测仅在双方支持新版格式时附上当前时间。
  } else if (connection->has_feature(CEPH_FEATURE_MSGR_KEEPALIVE2)) {
    struct ceph_timespec ts;
    utime_t t = ceph_clock_now();
    t.encode_timeval(&ts);
    connection->outgoing_bl.append(CEPH_MSGR_TAG_KEEPALIVE2);
    connection->outgoing_bl.append((char *)&ts, sizeof(ts));
  } else {
    // 兼容旧端时只发送标签。
    connection->outgoing_bl.append(CEPH_MSGR_TAG_KEEPALIVE);
  }
}

// 用应答中回显的探测发送时间更新记录，失败时不推进。
CtPtr ProtocolV1::handle_keepalive2_ack(char *buffer, int r) {
  ldout(cct, 20) << __func__ << " r=" << r << dendl;

  if (r < 0) {
    ldout(cct, 1) << __func__ << " read keeplive timespec failed" << dendl;
    return _fault();
  }

  ceph_timespec *t;
  t = (ceph_timespec *)buffer;
  connection->set_last_keepalive_ack(utime_t(*t));
  ldout(cct, 20) << __func__ << " got KEEPALIVE_ACK" << dendl;

  return CONTINUE(wait_message);
}

// 按对端累计确认序号回收可靠发送引用，不据此判断业务操作结果。
CtPtr ProtocolV1::handle_tag_ack(char *buffer, int r) {
  ldout(cct, 20) << __func__ << " r=" << r << dendl;

  if (r < 0) {
    ldout(cct, 1) << __func__ << " read ack seq failed" << dendl;
    return _fault();
  }

  // 读满后才从临时缓冲取出小端序确认上界。
  ceph_le64 seq;
  seq = *(ceph_le64 *)buffer;
  ldout(cct, 20) << __func__ << " got ACK" << dendl;

  ldout(cct, 15) << __func__ << " got ack seq " << seq << dendl;
  // trim sent list
  // 每次至多移出 128 条，局部数组让引用在解锁后释放。
  static const int max_pending = 128;
  int i = 0;
  auto now = ceph::mono_clock::now();
  std::array<MessageRef, max_pending> pending;
  // 与发送追加和重连回排共用写锁，只截取已确认的有序前缀。
  connection->write_lock.lock();
  while (!sent.empty() && sent.front()->get_seq() <= seq && i < max_pending) {
    auto& m = pending[i++] = std::move(sent.front());
    sent.pop_front();
    ldout(cct, 10) << __func__ << " got ack seq " << seq
                   << " >= " << m->get_seq() << " on " << m << " " << *m
                   << dendl;
  }

  // 排空关闭期间最后一个待确认项消失时唤醒连接检查能否停止。
  if (unlikely(shutting_down) && sent_queue_empty()) {
    connection->center->dispatch_event_external(connection->write_handler);
  }

  connection->write_lock.unlock();
  connection->logger->tinc(l_msgr_handle_ack_lat, ceph::mono_clock::now() - now);

  return CONTINUE(wait_message);
}

// 收齐固定头后先核验长度字段所在的头部，再进入限流。
CtPtr ProtocolV1::handle_message_header(char *buffer, int r) {
  ldout(cct, 20) << __func__ << " r=" << r << dendl;

  if (r < 0) {
    ldout(cct, 1) << __func__ << " read message header failed" << dendl;
    return _fault();
  }

  ldout(cct, 20) << __func__ << " got MSG header" << dendl;

  // 保存头部副本，后续读帧尾还会复用临时缓冲。
  current_header = *((ceph_msg_header *)buffer);

  ldout(cct, 20) << __func__ << " got envelope type=" << current_header.type << " src "
                 << entity_name_t(current_header.src) << " front=" << current_header.front_len
                 << " data=" << current_header.data_len << " off " << current_header.data_off
                 << dendl;

  // 启用头部校验时只覆盖校验字段之前的字节。
  if (messenger->crcflags & MSG_CRC_HEADER) {
    __u32 header_crc = 0;
    header_crc = ceph_crc32c(0, (unsigned char *)&current_header,
                             sizeof(current_header) - sizeof(current_header.crc));
    // verify header crc
    // 校验不符就放弃此流，不能继续按可疑长度分配正文。
    if (header_crc != current_header.crc) {
      ldout(cct, 0) << __func__ << " got bad header crc " << header_crc
                    << " != " << current_header.crc << dendl;
      return _fault();
    }
  }

  // Reset state
  // 清理上一帧留下的缓冲引用，从消息条数额度开始申请。
  data_buf.clear();
  front.clear();
  middle.clear();
  data.clear();

  state = THROTTLE_MESSAGE;
  return CONTINUE(throttle_message);
}

// 每条消息先占用一个策略名额，未配置时直接进入字节限流。
CtPtr ProtocolV1::throttle_message() {
  ldout(cct, 20) << __func__ << dendl;

  if (connection->policy.throttler_messages) {
    ldout(cct, 10) << __func__ << " wants " << 1
                   << " message from policy throttler "
                   << connection->policy.throttler_messages->get_current()
                   << "/" << connection->policy.throttler_messages->get_max()
                   << dendl;
    // 非阻塞申请失败时停在当前状态，不占住事件线程等待。
    if (!connection->policy.throttler_messages->get_or_fail()) {
      ldout(cct, 1) << __func__ << " wants 1 message from policy throttle "
                     << connection->policy.throttler_messages->get_current()
                     << "/" << connection->policy.throttler_messages->get_max()
                     << " failed, just wait." << dendl;
      // following thread pool deal with th full message queue isn't a
      // short time, so we can wait a ms.
      // 没有已登记的唤醒事件才按配置的微秒间隔安排重试。
      if (connection->register_time_events.empty()) {
        connection->register_time_events.insert(
            connection->center->create_time_event(cct->_conf->ms_client_throttle_retry_time_interval,
                                                  connection->wakeup_handler));
      }
      return nullptr;
    }
  }

  // 进入下一状态也标记条数申请已通过，故障清理据此归还。
  state = THROTTLE_BYTES;
  return CONTINUE(throttle_bytes);
}

// 按三段正文总字节数申请连接策略额度，头尾不在计费范围内。
CtPtr ProtocolV1::throttle_bytes() {
  ldout(cct, 20) << __func__ << dendl;

  cur_msg_size = current_header.front_len + current_header.middle_len +
                 current_header.data_len;
  // 空正文跳过字节申请，条数限制仍然生效。
  if (cur_msg_size) {
    if (connection->policy.throttler_bytes) {
      ldout(cct, 10) << __func__ << " wants " << cur_msg_size
                     << " bytes from policy throttler "
                     << connection->policy.throttler_bytes->get_current() << "/"
                     << connection->policy.throttler_bytes->get_max() << dendl;
      // 字节不足时保留已拿到的条数名额，等唤醒后只重试本阶段。
      if (!connection->policy.throttler_bytes->get_or_fail(cur_msg_size)) {
        ldout(cct, 1) << __func__ << " wants " << cur_msg_size
                       << " bytes from policy throttler "
                       << connection->policy.throttler_bytes->get_current()
                       << "/" << connection->policy.throttler_bytes->get_max()
                       << " failed, just wait." << dendl;
        // following thread pool deal with th full message queue isn't a
        // short time, so we can wait a ms.
        // 复用已有唤醒安排，避免每次读事件都新建定时器。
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

  // 通过策略限流后还要检查分派队列的独立预算。
  state = THROTTLE_DISPATCH_QUEUE;
  return CONTINUE(throttle_dispatch_queue);
}

// 为即将交给分派层的非空正文预留队列字节数。
CtPtr ProtocolV1::throttle_dispatch_queue() {
  ldout(cct, 20) << __func__ << dendl;

  if (cur_msg_size) {
    // 队列额度不足时先不读取正文，已有的策略额度继续持有。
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
      // 只在没有登记事件时安排下一次队列额度检查。
      if (connection->register_time_events.empty()) {
        connection->register_time_events.insert(
            connection->center->create_time_event(cct->_conf->ms_client_throttle_retry_time_interval,
                                                  connection->wakeup_handler));
      }
      return nullptr;
    }
  }

  // 记录全部限流通过的时间，便于区分等待与后续读取耗时。
  throttle_stamp = ceph_clock_now();

  // 从此阶段到帧尾失败时，清理路径需检查三类额度。
  state = READ_MESSAGE_FRONT;
  return read_message_front();
}

// 前段非空才准备连续存储并指定为异步读取目标。
CtPtr ProtocolV1::read_message_front() {
  ldout(cct, 20) << __func__ << dendl;

  unsigned front_len = current_header.front_len;
  if (front_len) {
    // 已有存储时沿用，避免重复向缓冲链追加空间。
    if (!front.length()) {
      front.push_back(ceph::buffer::create(front_len));
    }
    return READB(front_len, front.c_str(), handle_message_front);
  }
  // 零长度段不发起读操作，直接检查中段。
  return read_message_middle();
}

// 前段读取失败时由故障路径回收额度，成功才继续解析中段。
CtPtr ProtocolV1::handle_message_front(char *buffer, int r) {
  ldout(cct, 20) << __func__ << " r=" << r << dendl;

  if (r < 0) {
    ldout(cct, 1) << __func__ << " read message front failed" << dendl;
    return _fault();
  }

  ldout(cct, 20) << __func__ << " got front " << front.length() << dendl;

  return read_message_middle();
}

// 中段按头部给出的独立长度读取，缺省时直接准备数据段。
CtPtr ProtocolV1::read_message_middle() {
  ldout(cct, 20) << __func__ << dendl;

  if (current_header.middle_len) {
    // 仅在尚无缓冲时分配，连接将直接写入这块存储。
    if (!middle.length()) {
      middle.push_back(ceph::buffer::create(current_header.middle_len));
    }
    return READB(current_header.middle_len, middle.c_str(),
                 handle_message_middle);
  }

  return read_message_data_prepare();
}

// 中段读齐后才能定位数据段起点，出错时终止当前帧。
CtPtr ProtocolV1::handle_message_middle(char *buffer, int r) {
  ldout(cct, 20) << __func__ << " r" << r << dendl;

  if (r < 0) {
    ldout(cct, 1) << __func__ << " read message middle failed" << dendl;
    return _fault();
  }

  ldout(cct, 20) << __func__ << " got middle " << middle.length() << dendl;

  return read_message_data_prepare();
}

// 按数据长度和页内偏移准备接收缓冲，并初始化分段读取进度。
CtPtr ProtocolV1::read_message_data_prepare() {
  ldout(cct, 20) << __func__ << dendl;

  unsigned data_len = current_header.data_len;
  unsigned data_off = current_header.data_off;

  // 非空数据才需要对齐存储和起始迭代器。
  if (data_len) {
    // get a buffer
#if 0
    // rx_buffers is broken by design... see
    //  http://tracker.ceph.com/issues/22480
    const auto p =
        connection->rx_buffers.find(current_header.tid);
    if (p != connection->rx_buffers.end()) {
      ldout(cct, 10) << __func__ << " seleting rx buffer v " << p->second.second
                     << " at offset " << data_off << " len "
                     << p->second.first.length() << dendl;
      data_buf = p->second.first;
      // make sure it's big enough
      if (data_buf.length() < data_len)
        data_buf.push_back(buffer::create(data_len - data_buf.length()));
      data_blp = data_buf.begin();
    } else {
      ldout(cct, 20) << __func__ << " allocating new rx buffer at offset "
                     << data_off << dendl;
      alloc_aligned_buffer(data_buf, data_len, data_off);
      data_blp = data_buf.begin();
    }
#else
    ldout(cct, 20) << __func__ << " allocating new rx buffer at offset "
		   << data_off << dendl;
    alloc_aligned_buffer(data_buf, data_len, data_off);
    data_blp = data_buf.begin();
#endif
  }

  // 剩余量只计算数据段字节，零值会直接进入帧尾。
  msg_left = data_len;

  return CONTINUE(read_message_data);
}

// 每次只向连接提交当前连续片段能容纳的字节数。
CtPtr ProtocolV1::read_message_data() {
  ldout(cct, 20) << __func__ << " msg_left=" << msg_left << dendl;

  if (msg_left > 0) {
    auto bp = data_blp.get_current_ptr();
    // 最后一片最多读到声明的数据末端，避免吞入帧尾。
    unsigned read_len = std::min(bp.length(), msg_left);

    return READB(read_len, bp.c_str(), handle_message_data);
  }

  // 所有数据片段都已接收，按协商格式读取尾部。
  return read_message_footer();
}

// 读取失败时不移动游标，读满时才把这一片纳入正文。
CtPtr ProtocolV1::handle_message_data(char *buffer, int r) {
  ldout(cct, 20) << __func__ << " r=" << r << dendl;

  if (r < 0) {
    ldout(cct, 1) << __func__ << " read data error " << dendl;
    return _fault();
  }

  // 回调参数表示完成状态，本次字节数由原游标和剩余量还原。
  auto bp = data_blp.get_current_ptr();
  unsigned read_len = std::min(bp.length(), msg_left);
  // 推进迭代器前检查片长能用有符号整数表示。
  ceph_assert(read_len <
	      static_cast<unsigned>(std::numeric_limits<int>::max()));
  data_blp += read_len;
  // 引用已填充的范围并扣减剩余字节，再循环检查下一片。
  data.append(bp, 0, read_len);
  msg_left -= read_len;

  return CONTINUE(read_message_data);
}

// 帧尾长度由消息认证特性决定，读错长度会破坏下一帧边界。
CtPtr ProtocolV1::read_message_footer() {
  ldout(cct, 20) << __func__ << dendl;

  // 帧尾仍归协议持有额度，直到交给消息或显式归还。
  state = READ_FOOTER_AND_DISPATCH;

  unsigned len;
  if (connection->has_feature(CEPH_FEATURE_MSG_AUTH)) {
    len = sizeof(ceph_msg_footer);
  } else {
    len = sizeof(ceph_msg_footer_old);
  }

  return READ(len, handle_message_footer);
}

// 收齐帧尾后检查完整性、解码、校验签名和序号，再选择分派方式。
CtPtr ProtocolV1::handle_message_footer(char *buffer, int r) {
  ldout(cct, 20) << __func__ << " r=" << r << dendl;

  if (r < 0) {
    ldout(cct, 1) << __func__ << " read footer data error " << dendl;
    return _fault();
  }

  ceph_msg_footer footer;
  ceph_msg_footer_old old_footer;

  // 新格式直接携带签名，旧格式需复制校验值和标志并补零签名。
  if (connection->has_feature(CEPH_FEATURE_MSG_AUTH)) {
    footer = *((ceph_msg_footer *)buffer);
  } else {
    old_footer = *((ceph_msg_footer_old *)buffer);
    footer.front_crc = old_footer.front_crc;
    footer.middle_crc = old_footer.middle_crc;
    footer.data_crc = old_footer.data_crc;
    footer.sig = 0;
    footer.flags = old_footer.flags;
  }

  // 缺少完成标志表示发送方中止了这条消息，不能交给解码器。
  int aborted = (footer.flags & CEPH_MSG_FOOTER_COMPLETE) == 0;
  ldout(cct, 10) << __func__ << " aborted = " << aborted << dendl;
  if (aborted) {
    ldout(cct, 0) << __func__ << " got " << front.length() << " + "
                  << middle.length() << " + " << data.length()
                  << " byte message.. ABORTED" << dendl;
    return _fault();
  }

  ldout(cct, 20) << __func__ << " got " << front.length() << " + "
                 << middle.length() << " + " << data.length() << " byte message"
                 << dendl;

  // 排空关闭期间丢弃新消息，手动归还三类额度后继续读取控制帧。
  if (shutting_down || connection->is_shutdown()) {
    ldout(cct, 10) << __func__ << " shutting down, dropping incoming message" << dendl;
    if (connection->policy.throttler_messages)
      connection->policy.throttler_messages->put();
    if (connection->policy.throttler_bytes)
      connection->policy.throttler_bytes->put(cur_msg_size);
    // 此处没有消息对象接管队列预留量，必须直接释放。
    connection->dispatch_queue->dispatch_throttle_release(cur_msg_size);
    state = OPENED;
    return CONTINUE(wait_message);
  }

  // 按校验配置和头部类型解码三段正文，并关联当前连接。
  Message *_message = decode_message(cct, messenger->crcflags, current_header,
                                    footer, front, middle, data, connection);
  // 解码失败时额度仍属于读取阶段，交由故障清理。
  if (!_message) {
    ldout(cct, 1) << __func__ << " decode message failed " << dendl;
    return _fault();
  }

  // 接管解码器交出的已有引用，不再额外增加引用计数。
  auto message = ceph::ref_t<Message>(_message, false); /* consume ref */
  _message = nullptr;

  //
  //  Check the signature if one should be present.  A zero return indicates
  //  success. PLR
  //

  // 没有会话处理器时跳过签名检查，有处理器时非零结果中止接收。
  if (session_security.get() == NULL) {
    ldout(cct, 10) << __func__ << " no session security set" << dendl;
  } else {
    if (session_security->check_message_signature(message.get())) {
      ldout(cct, 0) << __func__ << " Signature check failed" << dendl;
      return _fault();
    }
  }
  // 将策略额度的释放责任转给消息对象，避免正常分派后再由协议归还。
  message->set_byte_throttler(connection->policy.throttler_bytes);
  message->set_message_throttler(connection->policy.throttler_messages);

  // store reservation size in message, so we don't get confused
  // by messages entering the dispatch queue through other paths.
  // 分派层依据单独记录的字节数在处理结束或丢弃时释放队列额度。
  message->set_dispatch_throttle_size(cur_msg_size);

  // 分别保留到达、通过限流和解码完成的时间点。
  message->set_recv_stamp(recv_stamp);
  message->set_throttle_stamp(throttle_stamp);
  message->set_recv_complete_stamp(ceph_clock_now());

  // check received seq#.  if it is old, drop the message.
  // note that incoming messages may skip ahead.  this is convenient for the
  // client side queueing because messages can't be renumbered, but the (kernel)
  // client will occasionally pull a message out of the sent queue to send
  // elsewhere.  in that case it doesn't matter if we "got" it or not.
  uint64_t cur_seq = in_seq;
  // 旧序号或重复序号不再分派，也不推进确认上界。
  if (message->get_seq() <= cur_seq) {
    ldout(cct, 0) << __func__ << " got old message " << message->get_seq()
                  << " <= " << cur_seq << " " << message << " " << *message
                  << ", discarding" << dendl;
    // 同时协商了重连序号并启用严格检查时，旧消息触发断言。
    if (connection->has_feature(CEPH_FEATURE_RECONNECT_SEQ) &&
        cct->_conf->ms_die_on_old_message) {
      ceph_assert(0 == "old msgs despite reconnect_seq feature");
    }
    // 此处直接结束调用链，没有经过下方恢复就绪状态的公共出口。
    return nullptr;
  }
  // 序号可以向前跳跃，只有配置要求时才因缺号触发断言。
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
  // 在分派前推进接收上界，累计确认只反映协议接收进度。
  in_seq = message->get_seq();
  ldout(cct, 5) << " rx " << message->get_source() << " seq "
                << message->get_seq() << " " << message << " " << *message
                << dendl;

  bool need_dispatch_writer = false;
  // 可靠模式每收一条增加一次待确认计数，写事件可合并发送。
  if (!connection->policy.lossy) {
    ack_left++;
    need_dispatch_writer = true;
  }

  // 在可能释放连接锁的分派之前恢复帧边界状态。
  state = OPENED;

  ceph::mono_time fast_dispatch_time;

  if (connection->is_blackhole()) {
    ldout(cct, 10) << __func__ << " blackhole " << *message << dendl;
    goto out;
  }

  connection->logger->inc(l_msgr_recv_messages);
  connection->logger->inc(
      l_msgr_recv_bytes,
      cur_msg_size + sizeof(ceph_msg_header) + sizeof(ceph_msg_footer));

  // 先让信使执行快速预处理，再选择实际投递路径。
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
  // 支持快速分派时在当前线程调用上层，先释放连接锁以允许回调重入。
  } else if (messenger->ms_can_fast_dispatch(*message)) {
    connection->lock.unlock();
    connection->dispatch_queue->fast_dispatch(message);
    connection->recv_start_time = ceph::mono_clock::now();
    connection->logger->tinc(l_msgr_running_fast_dispatch_time,
                             connection->recv_start_time - fast_dispatch_time);
    // 取回连接锁后继续收尾，下一次读标签前还会复查状态。
    connection->lock.lock();
  } else {
    // 普通路径在移交引用前取出优先级，用连接编号区分队列来源。
    auto p = message->get_priority();
    connection->dispatch_queue->enqueue(std::move(message), p, connection->conn_id);
  }

 out:
  // clean up local buffer references
  // 释放协议局部持有的缓冲，已移交的消息仍可保留自己的引用。
  data_buf.clear();
  front.clear();
  middle.clear();
  data.clear();

  // 快速分派期间连接可能已关闭，仍连接时才唤醒写端发送累计确认。
  if (need_dispatch_writer && connection->is_connected()) {
    connection->center->dispatch_event_external(connection->write_handler);
  }

  return CONTINUE(wait_message);
}

// 对端丢失会话时清除旧会话积压和序号，避免跨会话重发。
void ProtocolV1::session_reset() {
  ldout(cct, 10) << __func__ << " started" << dendl;

  // 持写锁把丢弃队列和重置编号放在同一次状态变更中。
  std::lock_guard<std::mutex> l(connection->write_lock);
  if (connection->delay_state) {
    // 延迟队列中的旧消息也不能交给新会话。
    connection->delay_state->discard();
  }

  // 按连接编号撤回未分派项，再放弃待发和待确认项。
  connection->dispatch_queue->discard_queue(connection->conn_id);
  discard_out_queue();
  // note: we need to clear outgoing_bl here, but session_reset may be
  // called by other thread, so let caller clear this itself!
  // outgoing_bl.clear();

  // 向上层排入远端重置通知，区别于本地停止通知。
  connection->dispatch_queue->queue_remote_reset(connection);

  // 重新选择发送起点，清零接收上界和握手序号。
  randomize_out_seq();

  in_seq = 0;
  connect_seq = 0;
  // it's safe to directly set 0, double locked
  ack_left = 0;
  // 清除曾就绪标志并暂停普通写入，等待新握手。
  once_ready = false;
  can_write = WriteStatus::NOWRITE;
}

// 重置会话时根据认证特性选取发送序号基值。
void ProtocolV1::randomize_out_seq() {
  if (connection->get_features() & CEPH_FEATURE_MSG_AUTH) {
    // Set out_seq to a random value, so CRC won't be predictable.
    // 随机基值限制在低 31 位，实际发帧时还会先递增。
    auto rand_seq = ceph::util::generate_random_number<uint64_t>(0, SEQ_MASK);
    ldout(cct, 10) << __func__ << " randomize_out_seq " << rand_seq << dendl;
    out_seq = rand_seq;
  } else {
    // previously, seq #'s always started at 0.
    out_seq = 0;
  }
}

// 在所属事件线程按最终发送顺序补齐帧头、正文和帧尾。
ssize_t ProtocolV1::write_message(const MessageRef& m, ceph::buffer::list &bl, bool more) {
  FUNCTRACE(cct);
  ceph_assert(connection->center->in_thread());
  // 出队后才分配序号，优先级调整不会造成线上序号倒置。
  m->set_seq(++out_seq);

  // 序号参与头部校验，必须在填入后计算。
  if (messenger->crcflags & MSG_CRC_HEADER) {
    m->calc_header_crc();
  }

  ceph_msg_header &header = m->get_header();
  ceph_msg_footer &footer = m->get_footer();

  // TODO: let sign_message could be reentry?
  // Now that we have all the crcs calculated, handle the
  // digital signature for the message, if the AsyncConnection has session
  // security set up.  Some session security options do not
  // actually calculate and check the signature, but they should
  // handle the calls to sign_message and check_signature.  PLR
  // 已安装会话处理器时才签名，此处签名返回非零也继续组帧。
  if (session_security.get() == NULL) {
    ldout(cct, 20) << __func__ << " no session security" << dendl;
  } else {
    if (session_security->sign_message(m.get())) {
      ldout(cct, 20) << __func__ << " failed to sign m=" << m
                     << "): sig = " << footer.sig << dendl;
    } else {
      ldout(cct, 20) << __func__ << " signed m=" << m
                     << "): sig = " << footer.sig << dendl;
    }
  }

  // 先写消息标签和固定头，接收端据此确定三段长度。
  connection->outgoing_bl.append(CEPH_MSGR_TAG_MSG);
  connection->outgoing_bl.append((char *)&header, sizeof(header));

  ldout(cct, 20) << __func__ << " sending message type=" << header.type
                 << " src " << entity_name_t(header.src)
                 << " front=" << header.front_len << " data=" << header.data_len
                 << " off " << header.data_off << dendl;

  // 短正文有多个片段时逐段复制合并，减少分散缓冲。
  if ((bl.length() <= ASYNC_COALESCE_THRESHOLD) && (bl.get_num_buffers() > 1)) {
    for (const auto &pb : bl.buffers()) {
      connection->outgoing_bl.append((char *)pb.c_str(), pb.length());
    }
  } else {
    // 其余情况直接接管缓冲链，避免复制大块数据。
    connection->outgoing_bl.claim_append(bl);
  }

  // send footer; if receiver doesn't support signatures, use the old footer
  // format
  ceph_msg_footer_old old_footer;
  // 仅协商了消息认证才发送含签名的完整帧尾。
  if (connection->has_feature(CEPH_FEATURE_MSG_AUTH)) {
    connection->outgoing_bl.append((char *)&footer, sizeof(footer));
  } else {
    // 旧格式中前段和中段校验值受头部校验开关控制。
    if (messenger->crcflags & MSG_CRC_HEADER) {
      old_footer.front_crc = footer.front_crc;
      old_footer.middle_crc = footer.middle_crc;
    } else {
      old_footer.front_crc = old_footer.middle_crc = 0;
    }
    // 数据校验有独立开关，完成标志始终保留。
    old_footer.data_crc =
        messenger->crcflags & MSG_CRC_DATA ? footer.data_crc : 0;
    old_footer.flags = footer.flags;
    connection->outgoing_bl.append((char *)&old_footer, sizeof(old_footer));
  }

  m->trace.event("async writing message");
  ldout(cct, 2) << __func__ << " sending message m=" << m
                << " seq=" << m->get_seq() << " " << *m << dendl;
  // 记录尝试前的积压字节，部分写时仅统计本次实际消耗量。
  ssize_t total_send_size = connection->outgoing_bl.length();
  // 后续是否还有消息由调用者提示，写失败返回负值供事件循环恢复。
  ssize_t rc = connection->_try_send(more);
  if (rc < 0) {
    ldout(cct, 1) << __func__ << " error sending " << m << ", "
                  << cpp_strerror(rc) << dendl;
  } else {
    connection->logger->inc(
        l_msgr_send_bytes, total_send_size - connection->outgoing_bl.length());
    ldout(cct, 10) << __func__ << " sending " << m
                   << (rc ? " continuely." : " done.") << dendl;
  }

#if defined(WITH_EVENTTRACE)
  if (m->get_type() == CEPH_MSG_OSD_OP)
    OID_EVENT_TRACE_WITH_MSG(m, "SEND_MSG_OSD_OP_END", false);
  else if (m->get_type() == CEPH_MSG_OSD_OPREPLY)
    OID_EVENT_TRACE_WITH_MSG(m, "SEND_MSG_OSD_OPREPLY_END", false);
#endif

  // 零表示本地输出链排空，可靠消息仍需等待对端确认。
  return rc;
}

// 断线后把未确认消息移到最高优先级队首，保持原发送顺序。
void ProtocolV1::requeue_sent() {
  // 旧写任务不再负责推进重排后的队列。
  write_in_progress = false;
  // 没有待确认项时无需创建优先级桶或调整序号。
  if (sent.empty()) {
    return;
  }

  auto &rq = out_q[CEPH_MSG_PRIO_HIGHEST];
  // 回退已分配的序号，重发时按原顺序逐条重新分配。
  out_seq -= sent.size();
  // 从尾部取出再插到队首，两次反向保留原有次序。
  for (; !sent.empty(); sent.pop_back()) {
    auto& m = sent.back();
    ldout(cct, 10) << __func__ << " " << *m << " for resend "
                   << " (" << m->get_seq() << ")" << dendl;
    // 清掉旧编码，重连后按新协商特性重新准备。
    m->clear_payload();
    rq.push_front(out_q_entry_t{ceph::buffer::list(), std::move(m), false});
  }
}

// 根据重连时对端报告的接收上界裁掉已收到的重发前缀。
uint64_t ProtocolV1::discard_requeued_up_to(uint64_t out_seq, uint64_t seq) {
  ldout(cct, 10) << __func__ << " " << seq << dendl;
  // 持写锁检查最高优先级桶，避免与并发入队交错。
  std::lock_guard<std::mutex> l(connection->write_lock);
  const auto it = out_q.find(CEPH_MSG_PRIO_HIGHEST);
  // 没有该桶时直接采用对端给出的序号作为发送基值。
  if (it == out_q.end()) {
    return seq;
  }
  auto &rq = it->second;
  // 有队列时从回退后的基值起算，每删一条才推进一次。
  uint64_t count = out_seq;
  for (; !rq.empty(); rq.pop_front()) {
    auto& m = rq.front().m;
    // 遇到未编号的新消息或超过确认上界的消息立即停止。
    if (m->get_seq() == 0 || m->get_seq() > seq) break;
    ldout(cct, 10) << __func__ << " " << *(m) << " for resend seq "
                   << m->get_seq() << " <= " << seq << ", discarding"
                   << dendl;
    count++;
  }
  // 清除空桶，保持出队时首桶必有元素的约定。
  if (rq.empty()) out_q.erase(it);
  return count;
}

/*
 * Tears down the message queues, and removes them from the
 * DispatchQueue Must hold write_lock prior to calling.
 */
// 调用方持写锁丢弃所有发送引用，分派队列由外层另行清理。
void ProtocolV1::discard_out_queue() {
  ldout(cct, 10) << __func__ << " started" << dendl;

  for (const auto& msg : sent) {
    ldout(cct, 20) << __func__ << " discard " << msg << dendl;
  }
  // 先释放已发待确认引用，再清空尚未发送的优先级桶。
  sent.clear();
  for ([[maybe_unused]] auto& [ prio, entries ] : out_q) {
    for (auto& entry : entries) {
      ldout(cct, 20) << __func__ << " discard " << entry.m << dendl;
    }
  }
  out_q.clear();
  // 清队后不能让旧任务标志阻止下次唤醒。
  write_in_progress = false;
}

// 丢弃本轮认证上下文、挑战应答及消息签名处理器。
void ProtocolV1::reset_security()
{
  ldout(cct, 5) << __func__ << dendl;

  auth_meta.reset(new AuthConnectionMeta);
  authorizer_more.clear();
  session_security.reset();
}

// 撤销旧流读写进度，按状态机已越过的限流阶段归还额度。
void ProtocolV1::reset_recv_state()
{
  ldout(cct, 5) << __func__ << dendl;

  // execute in the same thread that uses the `session_security`.
  // We need to do the warp because holding `write_lock` is not
  // enough as `write_event()` releases it just before calling
  // `write_message()`. `submit_to()` here is NOT blocking.
  // 写线程可能在锁外签名，跨线程重置要交给使用处理器的事件中心。
  if (!connection->center->in_thread()) {
    connection->center->submit_to(connection->center->get_id(), [this] {
      // Possibly unnecessary. See the comment in `deactivate_existing`.
      // 异步任务按连接锁再写锁的顺序重新保护认证状态。
      std::lock_guard<std::mutex> l(connection->lock);
      std::lock_guard<std::mutex> wl(connection->write_lock);
      ldout(cct, 5) << "reset_recv_state (warped) reseting security handlers"
                    << dendl;
      reset_security();
    }, /* always_async = */true);
  } else {
    // 已在所属事件线程时可直接释放旧会话处理器。
    reset_security();
  }

  // clean read and write callbacks
  // 取消待读长度和写完成回调，避免旧流完成后续接新握手。
  connection->pendingReadLen.reset();
  connection->writeCallback = {};

  // 只有越过条数限流且仍在读帧时才可能持有消息名额。
  if (state > THROTTLE_MESSAGE && state <= READ_FOOTER_AND_DISPATCH &&
      connection->policy.throttler_messages) {
    ldout(cct, 10) << __func__ << " releasing " << 1
                   << " message to policy throttler "
                   << connection->policy.throttler_messages->get_current()
                   << "/" << connection->policy.throttler_messages->get_max()
                   << dendl;
    connection->policy.throttler_messages->put();
  }
  // 等待字节额度本身不代表已取得额度，必须已进入下一阶段。
  if (state > THROTTLE_BYTES && state <= READ_FOOTER_AND_DISPATCH) {
    if (connection->policy.throttler_bytes) {
      ldout(cct, 10) << __func__ << " releasing " << cur_msg_size
                     << " bytes to policy throttler "
                     << connection->policy.throttler_bytes->get_current() << "/"
                     << connection->policy.throttler_bytes->get_max() << dendl;
      connection->policy.throttler_bytes->put(cur_msg_size);
    }
  }
  // 分派额度最后取得，只有开始读正文后才需在这里归还。
  if (state > THROTTLE_DISPATCH_QUEUE && state <= READ_FOOTER_AND_DISPATCH) {
    ldout(cct, 10)
        << __func__ << " releasing " << cur_msg_size
        << " bytes to dispatch_queue throttler "
        << connection->dispatch_queue->dispatch_throttler.get_current() << "/"
        << connection->dispatch_queue->dispatch_throttler.get_max() << dendl;
    connection->dispatch_queue->dispatch_throttle_release(cur_msg_size);
  }
}

// 在写锁内从最高优先级桶移出最早排队的条目。
ProtocolV1::out_q_entry_t ProtocolV1::_get_next_outgoing() {
  out_q_entry_t out_entry;
  // 空映射返回默认条目，写循环据空消息引用退出。
  if (auto it = out_q.begin(); it != out_q.end()) {
    auto& q = it->second;
    ceph_assert(!q.empty());
    out_entry = std::move(q.front());
    q.pop_front();
    // 最后一条移走后删除该桶，下一轮直接看到下一个优先级。
    if (q.empty()) {
      out_q.erase(it);
    }
  }
  return out_entry;
}

/**
 * Client Protocol V1
 **/

// 主动端先发送固定协议标识，此时还不能写普通消息。
CtPtr ProtocolV1::send_client_banner() {
  ldout(cct, 20) << __func__ << dendl;
  state = CONNECTING;

  ceph::buffer::list bl;
  bl.append(CEPH_BANNER, strlen(CEPH_BANNER));
  // 标识写完后再读取服务端的标识与地址对。
  return WRITE(bl, handle_client_banner_write);
}

// 写标识失败则转故障恢复，成功后切换到等待对端身份。
CtPtr ProtocolV1::handle_client_banner_write(int r) {
  ldout(cct, 20) << __func__ << " r=" << r << dendl;

  if (r < 0) {
    ldout(cct, 1) << __func__ << " write client banner failed" << dendl;
    return _fault();
  }
  ldout(cct, 10) << __func__ << " connect write banner done: "
                 << connection->get_peer_addr() << dendl;

  return wait_server_banner();
}

// 一次读齐标识、服务端公布地址和服务端观察到的本端地址。
CtPtr ProtocolV1::wait_server_banner() {
  state = CONNECTING_WAIT_BANNER_AND_IDENTIFY;

  ldout(cct, 20) << __func__ << dendl;

  ceph::buffer::list myaddrbl;
  unsigned banner_len = strlen(CEPH_BANNER);
  unsigned need_len = banner_len + sizeof(ceph_entity_addr) * 2;
  return READ(need_len, handle_server_banner_and_identify);
}

// 校验协议和目标身份，必要时学习本地地址后回送旧格式地址。
CtPtr ProtocolV1::handle_server_banner_and_identify(char *buffer, int r) {
  ldout(cct, 20) << __func__ << " r=" << r << dendl;

  // 读取失败时缓冲可能不完整，不能继续解码地址。
  if (r < 0) {
    ldout(cct, 1) << __func__ << " read banner and identify addresses failed"
                  << dendl;
    return _fault();
  }

  unsigned banner_len = strlen(CEPH_BANNER);
  // 固定标识不一致时终止本次握手。
  if (memcmp(buffer, CEPH_BANNER, banner_len)) {
    ldout(cct, 0) << __func__ << " connect protocol error (bad banner) on peer "
                  << connection->get_peer_addr() << dendl;
    return _fault();
  }

  ceph::buffer::list bl;
  entity_addr_t paddr, peer_addr_for_me;

  // 跳过标识，只将紧随的两个固定长度地址交给解码器。
  bl.append(buffer + banner_len, sizeof(ceph_entity_addr) * 2);
  auto p = bl.cbegin();
  try {
    // 第一个地址用于核实连接目标，第二个供本端学习自身地址。
    decode(paddr, p);
    decode(peer_addr_for_me, p);
  // 任一地址无法解码都不能继续握手。
  } catch (const ceph::buffer::error &e) {
    lderr(cct) << __func__ << " decode peer addr failed " << dendl;
    return _fault();
  }
  ldout(cct, 20) << __func__ << " connect read peer addr " << paddr
                 << " on socket " << connection->cs.fd() << dendl;

  // 对照原目标的旧协议地址，避免连接到错误实例。
  entity_addr_t peer_addr = connection->peer_addrs->legacy_addr();
  if (peer_addr != paddr) {
    // 对端未公布具体地址时，端口和实例随机标识必须同时匹配。
    if (paddr.is_blank_ip() && peer_addr.get_port() == paddr.get_port() &&
        peer_addr.get_nonce() == paddr.get_nonce()) {
      ldout(cct, 0) << __func__ << " connect claims to be " << paddr << " not "
                    << peer_addr << " - presumably this is the same node!"
                    << dendl;
    } else {
      ldout(cct, 10) << __func__ << " connect claims to be " << paddr << " not "
                     << peer_addr << dendl;
      return _fault();
    }
  }

  ldout(cct, 20) << __func__ << " connect peer addr for me is "
                 << peer_addr_for_me << dendl;
  // 本端尚无地址或首地址为空时才尝试学习。
  if (messenger->get_myaddrs().empty() ||
      messenger->get_myaddrs().front().is_blank_ip()) {
    sockaddr_storage ss;
    socklen_t len = sizeof(ss);
    // 取套接字本地端点，供配置选择本地观察结果时使用。
    getsockname(connection->cs.fd(), (sockaddr *)&ss, &len);
    entity_addr_t a;
    // 根据策略选择对端看到的地址或本地套接字地址。
    if (cct->_conf->ms_learn_addr_from_peer) {
      ldout(cct, 1) << __func__ << " peer " << connection->target_addr
		    << " says I am " << peer_addr_for_me << " (socket says "
		    << (sockaddr*)&ss << ")" << dendl;
      a = peer_addr_for_me;
    } else {
      ldout(cct, 1) << __func__ << " socket to  " << connection->target_addr
		    << " says I am " << (sockaddr*)&ss
		    << " (peer says " << peer_addr_for_me << ")" << dendl;
      a.set_sockaddr((sockaddr *)&ss);
    }
    // 将候选地址标为旧格式并清零端口，避免发布临时连接端口。
    a.set_type(entity_addr_t::TYPE_LEGACY); // anything but NONE; learned_addr ignores this
    a.set_port(0);
    // 学习地址可能取得信使锁，先放开连接锁。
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
    // 重新持锁后检查连接是否已被关闭或替换，过期握手不再回写地址。
    connection->lock.lock();
    if (state != CONNECTING_WAIT_BANNER_AND_IDENTIFY) {
      ldout(cct, 1) << __func__
                  << " state changed while learned_addr, mark_down or "
		    << " replacing must be happened just now" << dendl;
      return nullptr;
    }
  }

  ceph::buffer::list myaddrbl;
  // 使用学习后的本端旧格式地址，尚未协商特性时按零特性编码。
  encode(messenger->get_myaddr_legacy(), myaddrbl, 0);  // legacy
  return WRITE(myaddrbl, handle_my_addr_write);
}

// 地址写失败则中断，成功才允许构造连接请求。
CtPtr ProtocolV1::handle_my_addr_write(int r) {
  ldout(cct, 20) << __func__ << " r=" << r << dendl;

  if (r < 0) {
    ldout(cct, 2) << __func__ << " connect couldn't write my addr, "
                  << cpp_strerror(r) << dendl;
    return _fault();
  }
  ldout(cct, 10) << __func__ << " connect sent my addr "
                 << messenger->get_myaddr_legacy() << dendl;

  return CONTINUE(send_connect_message);
}

// 为首次握手、认证挑战或序号重试构造本轮连接请求。
CtPtr ProtocolV1::send_connect_message()
{
  state = CONNECTING_SEND_CONNECT_MSG;

  ldout(cct, 20) << __func__ << dendl;
  ceph_assert(messenger->auth_client);

  ceph::buffer::list auth_bl;
  vector<uint32_t> preferred_modes;

  // 非监视器连接监视器时跳过这里的授权数据生成。
  if (connection->peer_type != CEPH_ENTITY_TYPE_MON ||
      messenger->get_myname().type() == CEPH_ENTITY_TYPE_MON) {
    // 已有挑战应答时直接复用，避免重新生成初始请求。
    if (authorizer_more.length()) {
      ldout(cct,10) << __func__ << " using augmented (challenge) auth payload"
		    << dendl;
      auth_bl = authorizer_more;
    } else {
      // 保留本轮认证上下文引用，跨越释放连接锁的外部调用。
      auto am = auth_meta;
      authorizer_more.clear();
      connection->lock.unlock();
      // 让认证客户端填入认证方法和随请求发送的授权载荷。
      int r = messenger->auth_client->get_auth_request(
	connection, am.get(),
	&am->auth_method, &preferred_modes, &auth_bl);
      // 取回锁后同时检查认证结果和握手阶段，不能发送失效的请求。
      connection->lock.lock();
      if (r < 0) {
	return _fault();
      }
      if (state != CONNECTING_SEND_CONNECT_MSG) {
	ldout(cct, 1) << __func__ << " state changed!" << dendl;
	return _fault();
      }
    }
  }

  ceph_msg_connect connect;
  // 公布本端支持的特性和角色，服务端据角色选择连接策略。
  connect.features = connection->policy.features_supported;
  connect.host_type = messenger->get_myname().type();
  // 全局序号比较连接尝试的新旧，会话序号表示本会话的重连进度。
  connect.global_seq = global_seq;
  connect.connect_seq = connect_seq;
  // 按主动端角色选择与对端实体类型对应的协议版本。
  connect.protocol_version =
      messenger->get_proto_version(connection->peer_type, true);
  // 有授权数据才声明其方法和字节数，否则两个字段都置零。
  if (auth_bl.length()) {
    ldout(cct, 10) << __func__
                   << " connect_msg.authorizer_len=" << auth_bl.length()
                   << " protocol=" << auth_meta->auth_method << dendl;
    connect.authorizer_protocol = auth_meta->auth_method;
    connect.authorizer_len = auth_bl.length();
  } else {
    connect.authorizer_protocol = 0;
    connect.authorizer_len = 0;
  }

  connect.flags = 0;
  // 请求中的有损标志只表达本端策略，最终以服务端回复为准。
  if (connection->policy.lossy) {
    connect.flags |=
        CEPH_MSG_CONNECT_LOSSY;  // this is fyi, actually, server decides!
  }

  ceph::buffer::list bl;
  // 固定请求头后紧跟声明长度的授权数据。
  bl.append((char *)&connect, sizeof(connect));
  if (auth_bl.length()) {
    bl.append(auth_bl.c_str(), auth_bl.length());
  }

  ldout(cct, 10) << __func__ << " connect sending gseq=" << global_seq
                 << " cseq=" << connect_seq
                 << " proto=" << connect.protocol_version << dendl;

  // 等本地请求写完后再收本轮回复。
  return WRITE(bl, handle_connect_message_write);
}

// 请求写出失败进入故障路径，成功也仍需等待对端裁决。
CtPtr ProtocolV1::handle_connect_message_write(int r) {
  ldout(cct, 20) << __func__ << " r=" << r << dendl;

  if (r < 0) {
    ldout(cct, 2) << __func__ << " connect couldn't send reply "
                  << cpp_strerror(r) << dendl;
    return _fault();
  }

  ldout(cct, 20) << __func__
                 << " connect wrote (self +) cseq, waiting for reply" << dendl;

  return wait_connect_reply();
}

// 清掉上轮结果，先读固定回复再按其中的长度补读认证数据。
CtPtr ProtocolV1::wait_connect_reply() {
  ldout(cct, 20) << __func__ << dendl;

  connect_reply = {};
  return READ(sizeof(connect_reply), handle_connect_reply_1);
}

// 固定回复读失败即停止，成功时保留副本供后续标签判断。
CtPtr ProtocolV1::handle_connect_reply_1(char *buffer, int r) {
  ldout(cct, 20) << __func__ << " r=" << r << dendl;

  if (r < 0) {
    ldout(cct, 1) << __func__ << " read connect reply failed" << dendl;
    return _fault();
  }

  connect_reply = *((ceph_msg_connect_reply *)buffer);

  ldout(cct, 20) << __func__ << " connect got reply tag "
                 << (int)connect_reply.tag << " connect_seq "
                 << connect_reply.connect_seq << " global_seq "
                 << connect_reply.global_seq << " proto "
                 << connect_reply.protocol_version << " flags "
                 << (int)connect_reply.flags << " features "
                 << connect_reply.features << dendl;

  // 存在认证尾随数据时须先消费完，避免误当成后续序号。
  if (connect_reply.authorizer_len) {
    return wait_connect_reply_auth();
  }

  // 没有认证数据时直接解释回复标签。
  return handle_connect_reply_2();
}

// 使用共享临时缓冲读取认证回复，要求长度严格小于 4096 字节。
CtPtr ProtocolV1::wait_connect_reply_auth() {
  ldout(cct, 20) << __func__ << dendl;

  ldout(cct, 10) << __func__
                 << " reply.authorizer_len=" << connect_reply.authorizer_len
                 << dendl;

  ceph_assert(connect_reply.authorizer_len < 4096);

  return READ(connect_reply.authorizer_len, handle_connect_reply_auth);
}

// 认证回复读齐后区分追加挑战和最终验证，失败则退出握手。
CtPtr ProtocolV1::handle_connect_reply_auth(char *buffer, int r) {
  ldout(cct, 20) << __func__ << " r=" << r << dendl;

  if (r < 0) {
    ldout(cct, 1) << __func__ << " read connect reply authorizer failed"
                  << dendl;
    return _fault();
  }

  ceph::buffer::list authorizer_reply;
  // 拷贝出本轮认证数据，后续读取可以复用临时缓冲。
  authorizer_reply.append(buffer, connect_reply.authorizer_len);

  // 与请求端使用相同的角色条件决定是否调用认证客户端。
  if (connection->peer_type != CEPH_ENTITY_TYPE_MON ||
      messenger->get_myname().type() == CEPH_ENTITY_TYPE_MON) {
    auto am = auth_meta;
    bool more = (connect_reply.tag == CEPH_MSGR_TAG_CHALLENGE_AUTHORIZER);
    ceph::buffer::list auth_retry_bl;
    int r;
    // 保留认证上下文并在连接锁外执行认证回调。
    connection->lock.unlock();
    if (more) {
      // 挑战路径生成下一轮需要附带的应答。
      r = messenger->auth_client->handle_auth_reply_more(
	connection, am.get(), authorizer_reply, &auth_retry_bl);
    } else {
      // these aren't used for v1
      CryptoKey skey;
      string con_secret;
      // 最终回复交给认证客户端验证，第一版协议不消费这里的两个输出。
      r = messenger->auth_client->handle_auth_done(
	connection, am.get(),
	0 /* global id */, 0 /* con mode */,
	authorizer_reply,
	&skey, &con_secret);
    }
    // 回调期间可能发生关闭或替换，重新持锁确认仍是原握手阶段。
    connection->lock.lock();
    if (state != CONNECTING_SEND_CONNECT_MSG) {
      ldout(cct, 1) << __func__ << " state changed" << dendl;
      return _fault();
    }
    // 认证返回负值时不再处理成功标签。
    if (r < 0) {
      return _fault();
    }
    // 挑战处理成功后保存应答，沿当前流重发连接请求。
    if (more && r == 0) {
      authorizer_more = auth_retry_bl;
      return CONTINUE(send_connect_message);
    }
  }

  return handle_connect_reply_2();
}

// 按服务端标签决定重试范围、是否交换序号以及何时进入就绪流程。
CtPtr ProtocolV1::handle_connect_reply_2() {
  ldout(cct, 20) << __func__ << dendl;

  // 对端要求的特性无法满足时不能继续本轮握手。
  if (connect_reply.tag == CEPH_MSGR_TAG_FEATURES) {
    ldout(cct, 0) << __func__ << " connect protocol feature mismatch, my "
                  << std::hex << connection->policy.features_supported
                  << " < peer " << connect_reply.features << " missing "
                  << (connect_reply.features &
                      ~connection->policy.features_supported)
                  << std::dec << dendl;
    return _fault();
  }

  // 版本不匹配时走连接故障路径。
  if (connect_reply.tag == CEPH_MSGR_TAG_BADPROTOVER) {
    ldout(cct, 0) << __func__ << " connect protocol version mismatch, my "
                  << messenger->get_proto_version(connection->peer_type, true)
                  << " != " << connect_reply.protocol_version << dendl;
    return _fault();
  }

  // 授权被拒后清除挑战应答，避免把旧应答带到下次尝试。
  if (connect_reply.tag == CEPH_MSGR_TAG_BADAUTHORIZER) {
    ldout(cct, 0) << __func__ << " connect got BADAUTHORIZER" << dendl;
    authorizer_more.clear();
    return _fault();
  }

  // 对端已无旧会话，丢掉旧队列并按初始会话序号重新请求。
  if (connect_reply.tag == CEPH_MSGR_TAG_RESETSESSION) {
    ldout(cct, 0) << __func__ << " connect got RESETSESSION" << dendl;
    session_reset();
    connect_seq = 0;

    // see session_reset
    // 此处由事件线程清理旧输出字节，避免拼到新握手前面。
    connection->outgoing_bl.clear();

    return CONTINUE(send_connect_message);
  }

  // 全局序号过旧时以对端记录为下界申请更新值，在原流重试。
  if (connect_reply.tag == CEPH_MSGR_TAG_RETRY_GLOBAL) {
    global_seq = messenger->get_global_seq(connect_reply.global_seq);
    ldout(cct, 5) << __func__ << " connect got RETRY_GLOBAL "
                  << connect_reply.global_seq << " chose new " << global_seq
                  << dendl;
    return CONTINUE(send_connect_message);
  }

  // 会话重试必须前进，直接采用服务端指定的连接序号。
  if (connect_reply.tag == CEPH_MSGR_TAG_RETRY_SESSION) {
    ceph_assert(connect_reply.connect_seq > connect_seq);
    ldout(cct, 5) << __func__ << " connect got RETRY_SESSION " << connect_seq
                  << " -> " << connect_reply.connect_seq << dendl;
    connect_seq = connect_reply.connect_seq;
    return CONTINUE(send_connect_message);
  }

  // 双向竞争落败后进入等待状态，让故障路径按最大间隔退避。
  if (connect_reply.tag == CEPH_MSGR_TAG_WAIT) {
    ldout(cct, 1) << __func__ << " connect got WAIT (connection race)" << dendl;
    state = WAIT;
    return _fault();
  }

  uint64_t feat_missing;
  // 即使对端允许接入，也要验证本端必需的特性是否全部具备。
  feat_missing =
      connection->policy.features_required & ~(uint64_t)connect_reply.features;
  if (feat_missing) {
    ldout(cct, 1) << __func__ << " missing required features " << std::hex
                  << feat_missing << std::dec << dendl;
    return _fault();
  }

  // 序号协商要求先读对端接收上界，再回送本端上界。
  if (connect_reply.tag == CEPH_MSGR_TAG_SEQ) {
    ldout(cct, 10)
        << __func__
        << " got CEPH_MSGR_TAG_SEQ, reading acked_seq and writing in_seq"
        << dendl;

    return wait_ack_seq();
  }

  if (connect_reply.tag == CEPH_MSGR_TAG_READY) {
    ldout(cct, 10) << __func__ << " got CEPH_MSGR_TAG_READY " << dendl;
  }

  // 未被前述分支截走的回复都进入就绪流程，此处没有额外的标签白名单。
  return client_ready();
}

// 读取紧跟握手回复的八字节序号，这里没有普通确认标签。
CtPtr ProtocolV1::wait_ack_seq() {
  ldout(cct, 20) << __func__ << dendl;

  return READ(sizeof(uint64_t), handle_ack_seq);
}

// 读失败则放弃本轮同步，读齐后用对端进度裁剪待重发队列。
CtPtr ProtocolV1::handle_ack_seq(char *buffer, int r) {
  ldout(cct, 20) << __func__ << " r=" << r << dendl;

  if (r < 0) {
    ldout(cct, 1) << __func__ << " read connect ack seq failed" << dendl;
    return _fault();
  }

  uint64_t newly_acked_seq = 0;

  newly_acked_seq = *((uint64_t *)buffer);
  ldout(cct, 2) << __func__ << " got newly_acked_seq " << newly_acked_seq
                << " vs out_seq " << out_seq << dendl;
  // 更新回退过的发送基值，避免给已确认前缀重新编号。
  out_seq = discard_requeued_up_to(out_seq, newly_acked_seq);

  ceph::buffer::list bl;
  // 回送本端已接收序号，让服务端也能裁掉相应重发项。
  uint64_t s = in_seq;
  bl.append((char *)&s, sizeof(s));

  return WRITE(bl, handle_in_seq_write);
}

// 只有接收上界写出成功才能结束主动端序号交换。
CtPtr ProtocolV1::handle_in_seq_write(int r) {
  ldout(cct, 20) << __func__ << " r=" << r << dendl;

  if (r < 0) {
    ldout(cct, 10) << __func__ << " failed to send in_seq " << dendl;
    return _fault();
  }

  ldout(cct, 10) << __func__ << " send in_seq done " << dendl;

  return client_ready();
}

// 固化协商结果、安装会话处理器并通知主动连接建立。
CtPtr ProtocolV1::client_ready() {
  ldout(cct, 20) << __func__ << dendl;

  // hooray!
  // 记住对端全局序号，可靠性采用服务端回复中的标志。
  peer_global_seq = connect_reply.global_seq;
  connection->policy.lossy = connect_reply.flags & CEPH_MSG_CONNECT_LOSSY;

  // 记录握手成功并核实双方已将连接序号推进到同一值。
  once_ready = true;
  connect_seq += 1;
  ceph_assert(connect_seq == connect_reply.connect_seq);
  // 成功后清除退避，只启用双方都支持的特性。
  backoff = utime_t();
  connection->set_features((uint64_t)connect_reply.features &
                           (uint64_t)connection->policy.features_supported);
  ldout(cct, 10) << __func__ << " connect success " << connect_seq
                 << ", lossy = " << connection->policy.lossy << ", features "
                 << connection->get_features() << dendl;

  // If we have an authorizer, get a new AuthSessionHandler to deal with
  // ongoing security of the connection.  PLR
  // 有授权器时按其协议、会话密钥和特性构造消息安全处理器。
  if (auth_meta->authorizer) {
    ldout(cct, 10) << __func__ << " setting up session_security with auth "
		   << auth_meta->authorizer.get() << dendl;
    session_security.reset(get_auth_session_handler(
        cct, auth_meta->authorizer->protocol,
	auth_meta->session_key,
        connection->get_features()));
  } else {
    // We have no authorizer, so we shouldn't be applying security to messages
    // in this AsyncConnection.  PLR
    ldout(cct, 10) << __func__ << " no authorizer, clearing session_security"
		   << dendl;
    // 无授权器时清除已有处理器，避免沿用旧会话状态。
    session_security.reset();
  }

  if (connection->delay_state) {
    ceph_assert(connection->delay_state->ready());
  }
  // 先排入普通连接通知，再同步调用快速连接回调。
  connection->dispatch_queue->queue_connect(connection);
  messenger->ms_deliver_handle_fast_connect(connection);

  // 通知之后才在公共入口放行排队的普通消息。
  return ready();
}

/**
 * Server Protocol V1
 **/

// 被动端发送协议标识和两个旧格式地址，顺序与主动端解码一致。
CtPtr ProtocolV1::send_server_banner() {
  ldout(cct, 20) << __func__ << dendl;
  state = ACCEPTING;

  ceph::buffer::list bl;

  bl.append(CEPH_BANNER, strlen(CEPH_BANNER));

  // as a server, we should have a legacy addr if we accepted this connection.
  // 先公布本端监听地址并记录对应端口。
  auto legacy = messenger->get_myaddrs().legacy_addr();
  encode(legacy, bl, 0);  // legacy
  connection->port = legacy.get_port();
  // 第二个地址告诉主动端本端观察到的对方端点。
  encode(connection->target_addr, bl, 0);  // legacy

  ldout(cct, 1) << __func__ << " sd=" << connection->cs.fd()
		<< " legacy " << legacy
		<< " socket_addr " << connection->socket_addr
		<< " target_addr " << connection->target_addr
		<< dendl;

  // 整个标识和地址对交给同一个写完成回调。
  return WRITE(bl, handle_server_banner_write);
}

// 服务端标识写失败时停止本轮接入，成功后等客户端身份。
CtPtr ProtocolV1::handle_server_banner_write(int r) {
  ldout(cct, 20) << __func__ << " r=" << r << dendl;

  if (r < 0) {
    ldout(cct, 1) << " write server banner failed" << dendl;
    return _fault();
  }
  ldout(cct, 10) << __func__ << " write banner and addr done: "
                 << connection->get_peer_addr() << dendl;

  return wait_client_banner();
}

// 客户端只回报一个地址，连同先前发送的标识一起读取。
CtPtr ProtocolV1::wait_client_banner() {
  ldout(cct, 20) << __func__ << dendl;

  return READ(strlen(CEPH_BANNER) + sizeof(ceph_entity_addr),
              handle_client_banner);
}

// 先检查读取结果和协议标识，再解析客户端公布的旧格式地址。
CtPtr ProtocolV1::handle_client_banner(char *buffer, int r) {
  ldout(cct, 20) << __func__ << " r=" << r << dendl;

  if (r < 0) {
    ldout(cct, 1) << __func__ << " read peer banner and addr failed" << dendl;
    return _fault();
  }

  // 标识不匹配时不能按第一版地址布局继续读取。
  if (memcmp(buffer, CEPH_BANNER, strlen(CEPH_BANNER))) {
    ldout(cct, 1) << __func__ << " accept peer sent bad banner '" << buffer
                  << "' (should be '" << CEPH_BANNER << "')" << dendl;
    return _fault();
  }

  ceph::buffer::list addr_bl;
  entity_addr_t peer_addr;

  // 跳过固定标识，仅解码后面的地址结构。
  addr_bl.append(buffer + strlen(CEPH_BANNER), sizeof(ceph_entity_addr));
  try {
    auto ti = addr_bl.cbegin();
    decode(peer_addr, ti);
  // 地址解码异常按接入故障收尾。
  } catch (const ceph::buffer::error &e) {
    lderr(cct) << __func__ << " decode peer_addr failed " << dendl;
    return _fault();
  }

  ldout(cct, 10) << __func__ << " accept peer addr is " << peer_addr << dendl;
  // 对方未填地址时用套接字观察值补齐，同时保留它声明的端口。
  if (peer_addr.is_blank_ip()) {
    // peer apparently doesn't know what ip they have; figure it out for them.
    int port = peer_addr.get_port();
    peer_addr.set_sockaddr(connection->target_addr.get_sockaddr());
    peer_addr.set_port(port);

    ldout(cct, 0) << __func__ << " accept peer addr is really " << peer_addr
                  << " (socket is " << connection->target_addr << ")" << dendl;
  }
  // 将修正后的身份同时用于按地址查找连接和后续目标匹配。
  connection->set_peer_addr(peer_addr);  // so that connection_state gets set up
  connection->target_addr = peer_addr;

  return CONTINUE(wait_connect_message);
}

// 每轮清空旧请求，固定头决定是否还要读取授权载荷。
CtPtr ProtocolV1::wait_connect_message() {
  ldout(cct, 20) << __func__ << dendl;

  connect_msg = {};
  return READ(sizeof(connect_msg), handle_connect_message_1);
}

// 固定头读取失败即退出，成功后进入等待认证的状态。
CtPtr ProtocolV1::handle_connect_message_1(char *buffer, int r) {
  ldout(cct, 20) << __func__ << " r=" << r << dendl;

  if (r < 0) {
    ldout(cct, 1) << __func__ << " read connect msg failed" << dendl;
    return _fault();
  }

  connect_msg = *((ceph_msg_connect *)buffer);

  state = ACCEPTING_WAIT_CONNECT_MSG_AUTH;

  // 授权长度为零时无需补读，仍要经过策略和认证判断。
  if (connect_msg.authorizer_len) {
    return wait_connect_message_auth();
  }

  return handle_connect_message_2();
}

// 为请求声明的授权字节单独分配接收区，避免占用固定临时缓冲。
CtPtr ProtocolV1::wait_connect_message_auth() {
  ldout(cct, 20) << __func__ << dendl;
  authorizer_buf.clear();
  authorizer_buf.push_back(ceph::buffer::create(connect_msg.authorizer_len));
  return READB(connect_msg.authorizer_len, authorizer_buf.c_str(),
               handle_connect_message_auth);
}

// 授权数据完整读入后才继续检查连接请求，读取失败走故障恢复。
CtPtr ProtocolV1::handle_connect_message_auth(char *buffer, int r) {
  ldout(cct, 20) << __func__ << " r=" << r << dendl;

  if (r < 0) {
    ldout(cct, 1) << __func__ << " read connect authorizer failed" << dendl;
    return _fault();
  }

  return handle_connect_message_2();
}

// 服务端依次核验版本、特性和授权，再决定新建、替换或要求重试。
CtPtr ProtocolV1::handle_connect_message_2() {
  ldout(cct, 20) << __func__ << dendl;

  ldout(cct, 20) << __func__ << " accept got peer connect_seq "
                 << connect_msg.connect_seq << " global_seq "
                 << connect_msg.global_seq << dendl;

  // 按请求声明的实体类型选择策略，确定必需特性及会话保留方式。
  connection->set_peer_type(connect_msg.host_type);
  connection->policy = messenger->get_policy(connect_msg.host_type);

  ldout(cct, 10) << __func__ << " accept of host_type " << connect_msg.host_type
                 << ", policy.lossy=" << connection->policy.lossy
                 << " policy.server=" << connection->policy.server
                 << " policy.standby=" << connection->policy.standby
                 << " policy.resetcheck=" << connection->policy.resetcheck
		 << " features 0x" << std::hex << (uint64_t)connect_msg.features
		 << std::dec
                 << dendl;

  ceph_msg_connect_reply reply;
  ceph::buffer::list authorizer_reply;

  reply = {};
  // 从被动端视角取得期望版本，写入回复供对端比对。
  reply.protocol_version =
      messenger->get_proto_version(connection->peer_type, false);

  // mismatch?
  ldout(cct, 10) << __func__ << " accept my proto " << reply.protocol_version
                 << ", their proto " << connect_msg.protocol_version << dendl;

  // 版本不同直接回报错误标签，不进入认证和连接竞争。
  if (connect_msg.protocol_version != reply.protocol_version) {
    return send_connect_message_reply(CEPH_MSGR_TAG_BADPROTOVER, reply,
                                      authorizer_reply);
  }

  // require signatures for cephx?
  // 仅在使用此认证协议时追加签名和认证版本要求。
  if (connect_msg.authorizer_protocol == CEPH_AUTH_CEPHX) {
    // 存储、元数据和管理守护进程适用集群内部的要求。
    if (connection->peer_type == CEPH_ENTITY_TYPE_OSD ||
        connection->peer_type == CEPH_ENTITY_TYPE_MDS ||
        connection->peer_type == CEPH_ENTITY_TYPE_MGR) {
      // 全局或集群配置任一要求签名，就把消息认证列为必需特性。
      if (cct->_conf->cephx_require_signatures ||
          cct->_conf->cephx_cluster_require_signatures) {
        ldout(cct, 10)
            << __func__
            << " using cephx, requiring MSG_AUTH feature bit for cluster"
            << dendl;
        connection->policy.features_required |= CEPH_FEATURE_MSG_AUTH;
      }
      // 最低版本达到二时要求对端声明相应版本的完整特性掩码。
      if (cct->_conf->cephx_require_version >= 2 ||
          cct->_conf->cephx_cluster_require_version >= 2) {
        ldout(cct, 10)
            << __func__
            << " using cephx, requiring cephx v2 feature bit for cluster"
            << dendl;
        connection->policy.features_required |= CEPH_FEATUREMASK_CEPHX_V2;
      }
    } else {
      // 其余实体按全局和服务侧配置判断签名要求。
      if (cct->_conf->cephx_require_signatures ||
          cct->_conf->cephx_service_require_signatures) {
        ldout(cct, 10)
            << __func__
            << " using cephx, requiring MSG_AUTH feature bit for service"
            << dendl;
        connection->policy.features_required |= CEPH_FEATURE_MSG_AUTH;
      }
      // 服务侧同样检查最低认证版本，再补入必需特性。
      if (cct->_conf->cephx_require_version >= 2 ||
          cct->_conf->cephx_service_require_version >= 2) {
        ldout(cct, 10)
            << __func__
            << " using cephx, requiring cephx v2 feature bit for service"
            << dendl;
        connection->policy.features_required |= CEPH_FEATUREMASK_CEPHX_V2;
      }
    }
  }

  // 从必需集合扣除对端支持的位，仍有缺项就回复特性不兼容。
  uint64_t feat_missing =
      connection->policy.features_required & ~(uint64_t)connect_msg.features;
  if (feat_missing) {
    ldout(cct, 1) << __func__ << " peer missing required features " << std::hex
                  << feat_missing << std::dec << dendl;
    return send_connect_message_reply(CEPH_MSGR_TAG_FEATURES, reply,
                                      authorizer_reply);
  }

  // 在释放连接锁前保留授权缓冲和认证上下文引用。
  ceph::buffer::list auth_bl_copy = authorizer_buf;
  auto am = auth_meta;
  am->auth_method = connect_msg.authorizer_protocol;
  // 允许旧认证版本时，对不支持新版的对端跳过挑战。
  if (!HAVE_FEATURE((uint64_t)connect_msg.features, CEPHX_V2)) {
    // peer doesn't support it and we won't get here if we require it
    am->skip_authorizer_challenge = true;
  }
  // 在连接锁外调用认证服务，避免持锁进入上层。
  connection->lock.unlock();
  ldout(cct,10) << __func__ << " authorizor_protocol "
		<< connect_msg.authorizer_protocol
		<< " len " << auth_bl_copy.length()
		<< dendl;
  // 已有挑战表示本次是追加应答，返回值决定拒绝、继续挑战或通过。
  bool more = (bool)auth_meta->authorizer_challenge;
  int r = messenger->auth_server->handle_auth_request(
    connection,
    am.get(),
    more,
    am->auth_method,
    auth_bl_copy,
    &authorizer_reply);
  // 验证失败时先重新持锁确认仍可回复，再撤销安全处理器。
  if (r < 0) {
    connection->lock.lock();
    if (state != ACCEPTING_WAIT_CONNECT_MSG_AUTH) {
      ldout(cct, 1) << __func__ << " state changed" << dendl;
      return _fault();
    }
    ldout(cct, 0) << __func__ << ": got bad authorizer, auth_reply_len="
		  << authorizer_reply.length() << dendl;
    session_security.reset();
    // 回送授权被拒标签和认证服务提供的附加信息。
    return send_connect_message_reply(CEPH_MSGR_TAG_BADAUTHORIZER, reply,
				      authorizer_reply);
  }
  // 零表示仍需一轮认证，重新持锁核实状态后返回非空挑战。
  if (r == 0) {
    connection->lock.lock();
    if (state != ACCEPTING_WAIT_CONNECT_MSG_AUTH) {
      ldout(cct, 1) << __func__ << " state changed" << dendl;
      return _fault();
    }
    ldout(cct, 10) << __func__ << ": challenging authorizer" << dendl;
    ceph_assert(authorizer_reply.length());
    return send_connect_message_reply(CEPH_MSGR_TAG_CHALLENGE_AUTHORIZER,
				      reply, authorizer_reply);
  }

  // We've verified the authorizer for this AsyncConnection, so set up the
  // session security structure.  PLR
  ldout(cct, 10) << __func__ << " accept setting up session_security." << dendl;

  // 有损服务端若不按地址登记客户端，就跳过旧连接竞争直接接入。
  if (connection->policy.server &&
      connection->policy.lossy &&
      !connection->policy.register_lossy_clients) {
    // incoming lossy client, no need to register this connection
    // new session
    ldout(cct, 10) << __func__ << " accept new session" << dendl;
    connection->lock.lock();
    return open(reply, authorizer_reply);
  }

  // 仍在连接锁外按对端地址查表，持有引用跨过后续加锁。
  AsyncConnectionRef existing = messenger->lookup_conn(*connection->peer_addrs);

  connection->inject_delay();

  // 查表期间当前连接可能被终止，复查阶段后再处理竞争。
  connection->lock.lock();
  if (state != ACCEPTING_WAIT_CONNECT_MSG_AUTH) {
    ldout(cct, 1) << __func__ << " state changed" << dendl;
    return _fault();
  }

  // 替换后查到自身不构成冲突，也不能再次锁住自身。
  if (existing == connection) {
    existing = nullptr;
  }
  // 不同协议无法沿用这套握手状态，先终止旧连接。
  if (existing && existing->protocol->proto_type != 1) {
    ldout(cct,1) << __func__ << " existing " << existing << " proto "
		 << existing->protocol.get() << " version is "
		 << existing->protocol->proto_type << ", marking down" << dendl;
    existing->mark_down();
    existing = nullptr;
  }

  if (existing) {
    // There is no possible that existing connection will acquire this
    // connection's lock
    // 持有当前连接锁后再锁旧连接，固定旧状态和序号直到裁决完成。
    existing->lock.lock();  // skip lockdep check (we are locking a second
                            // AsyncConnection here)

    ldout(cct,10) << __func__ << " existing=" << existing << " exproto="
		  << existing->protocol.get() << dendl;
    ProtocolV1 *exproto = dynamic_cast<ProtocolV1 *>(existing->protocol.get());
    ceph_assert(exproto);
    ceph_assert(exproto->proto_type == 1);

    // 查到的旧连接已经关闭时释放旧锁，当前连接可以直接接入。
    if (exproto->state == CLOSED) {
      ldout(cct, 1) << __func__ << " existing " << existing
		    << " already closed." << dendl;
      existing->lock.unlock();
      existing = nullptr;

      return open(reply, authorizer_reply);
    }

    // 已有替换正在进行时不再抢占，把已知全局序号返回给请求方重试。
    if (exproto->replacing) {
      ldout(cct, 1) << __func__
                    << " existing racing replace happened while replacing."
                    << " existing_state="
                    << connection->get_state_name(existing->state) << dendl;
      reply.global_seq = exproto->peer_global_seq;
      existing->lock.unlock();
      return send_connect_message_reply(CEPH_MSGR_TAG_RETRY_GLOBAL, reply,
                                        authorizer_reply);
    }

    // 小于记录值的尝试已经过期，释放旧锁后要求更新全局序号。
    if (connect_msg.global_seq < exproto->peer_global_seq) {
      ldout(cct, 10) << __func__ << " accept existing " << existing << ".gseq "
                     << exproto->peer_global_seq << " > "
                     << connect_msg.global_seq << ", RETRY_GLOBAL" << dendl;
      reply.global_seq = exproto->peer_global_seq;  // so we can send it below..
      existing->lock.unlock();
      return send_connect_message_reply(CEPH_MSGR_TAG_RETRY_GLOBAL, reply,
                                        authorizer_reply);
    } else {
      ldout(cct, 10) << __func__ << " accept existing " << existing << ".gseq "
                     << exproto->peer_global_seq
                     << " <= " << connect_msg.global_seq << ", looks ok"
                     << dendl;
    }

    // 有损旧连接无需保留未确认队列，先重置会话再交给替换流程。
    if (existing->policy.lossy) {
      ldout(cct, 0)
          << __func__
          << " accept replacing existing (lossy) channel (new one lossy="
          << connection->policy.lossy << ")" << dendl;
      exproto->session_reset();
      return replace(existing, reply, authorizer_reply);
    }

    ldout(cct, 1) << __func__ << " accept connect_seq "
                  << connect_msg.connect_seq
                  << " vs existing csq=" << exproto->connect_seq
                  << " existing_state="
                  << connection->get_state_name(existing->state) << dendl;

    // 本地已有非零会话序号而对方从零开始，表明对方重置过会话。
    if (connect_msg.connect_seq == 0 && exproto->connect_seq > 0) {
      ldout(cct, 0)
          << __func__
          << " accept peer reset, then tried to connect to us, replacing"
          << dendl;
      // this is a hard reset from peer
      // 记下硬重置以跳过后续序号交换，是否清旧队列由重置检查策略决定。
      is_reset_from_peer = true;
      if (connection->policy.resetcheck) {
        exproto->session_reset();  // this resets out_queue, msg_ and
                                   // connect_seq #'s
      }
      return replace(existing, reply, authorizer_reply);
    }

    // 其余较小序号可能来自过期尝试或丢失的就绪回复。
    if (connect_msg.connect_seq < exproto->connect_seq) {
      // old attempt, or we sent READY but they didn't get it.
      ldout(cct, 10) << __func__ << " accept existing " << existing << ".cseq "
                     << exproto->connect_seq << " > " << connect_msg.connect_seq
                     << ", RETRY_SESSION" << dendl;
      // 要求对端使用比当前记录大一的序号，旧连接保持不变。
      reply.connect_seq = exproto->connect_seq + 1;
      existing->lock.unlock();
      return send_connect_message_reply(CEPH_MSGR_TAG_RETRY_SESSION, reply,
                                        authorizer_reply);
    }

    // 连接序号相同时需区分已建立的会话与双方同时发起的竞争。
    if (connect_msg.connect_seq == exproto->connect_seq) {
      // if the existing connection successfully opened, and/or
      // subsequently went to standby, then the peer should bump
      // their connect_seq and retry: this is not a connection race
      // we need to resolve here.
      // 旧连接已开放或待命时通常让请求方递增会话序号再试。
      if (exproto->state == OPENED || exproto->state == STANDBY) {
        ldout(cct, 10) << __func__ << " accept connection race, existing "
                       << existing << ".cseq " << exproto->connect_seq
                       << " == " << connect_msg.connect_seq
                       << ", OPEN|STANDBY, RETRY_SESSION " << dendl;
        // if connect_seq both zero, dont stuck into dead lock. it's ok to
        // replace
        // 开启重置检查且双方都为零时允许替换，避免反复重试。
        if (connection->policy.resetcheck && exproto->connect_seq == 0) {
          return replace(existing, reply, authorizer_reply);
        }

        reply.connect_seq = exproto->connect_seq + 1;
        existing->lock.unlock();
        return send_connect_message_reply(CEPH_MSGR_TAG_RETRY_SESSION, reply,
                                          authorizer_reply);
      }

      // connection race?
      // 双向建连按旧格式地址排序裁决，对端地址较小或旧端只作服务端时入站胜出。
      if (connection->peer_addrs->legacy_addr() < messenger->get_myaddr_legacy() ||
          existing->policy.server) {
        // incoming wins
        ldout(cct, 10) << __func__ << " accept connection race, existing "
                       << existing << ".cseq " << exproto->connect_seq
                       << " == " << connect_msg.connect_seq
                       << ", or we are server, replacing my attempt" << dendl;
        return replace(existing, reply, authorizer_reply);
      } else {
        // our existing outgoing wins
        ldout(messenger->cct, 10)
            << __func__ << " accept connection race, existing " << existing
            << ".cseq " << exproto->connect_seq
            << " == " << connect_msg.connect_seq << ", sending WAIT" << dendl;
        ceph_assert(connection->peer_addrs->legacy_addr() >
                    messenger->get_myaddr_legacy());
        // 本地主动连接胜出，释放旧锁后用保活请求推动它继续建连。
        existing->lock.unlock();
	// make sure we follow through with opening the existing
	// connection (if it isn't yet open) since we know the peer
	// has something to send to us.
	existing->send_keepalive();
        // 让竞争失败的对端等待，避免双方重复抢占。
        return send_connect_message_reply(CEPH_MSGR_TAG_WAIT, reply,
                                          authorizer_reply);
      }
    }

    // 剩余路径只接受更高的连接序号和不回退的全局序号。
    ceph_assert(connect_msg.connect_seq > exproto->connect_seq);
    ceph_assert(connect_msg.global_seq >= exproto->peer_global_seq);
    // 本地已归零而对端仍沿用旧会话时，按策略要求对方重置。
    if (connection->policy.resetcheck &&  // RESETSESSION only used by servers;
                                          // peers do not reset each other
        exproto->connect_seq == 0) {
      ldout(cct, 0) << __func__ << " accept we reset (peer sent cseq "
                    << connect_msg.connect_seq << ", " << existing
                    << ".cseq = " << exproto->connect_seq
                    << "), sending RESETSESSION " << dendl;
      existing->lock.unlock();
      return send_connect_message_reply(CEPH_MSGR_TAG_RESETSESSION, reply,
                                        authorizer_reply);
    }

    // reconnect
    ldout(cct, 10) << __func__ << " accept peer sent cseq "
                   << connect_msg.connect_seq << " > " << exproto->connect_seq
                   << dendl;
    // 新尝试可接续已有会话，旧连接锁交由替换流程释放。
    return replace(existing, reply, authorizer_reply);
  }  // existing
  // 未找到旧连接却收到重连请求时要求重置，替换后的再次握手除外。
  else if (!replacing && connect_msg.connect_seq > 0) {
    // we reset, and they are opening a new session
    ldout(cct, 0) << __func__ << " accept we reset (peer sent cseq "
                  << connect_msg.connect_seq << "), sending RESETSESSION"
                  << dendl;
    return send_connect_message_reply(CEPH_MSGR_TAG_RESETSESSION, reply,
                                      authorizer_reply);
  } else {
    // new session
    ldout(cct, 10) << __func__ << " accept new session" << dendl;
    existing = nullptr;
    // 首次接入或替换后的重试可直接构造成功回复。
    return open(reply, authorizer_reply);
  }
}

// 构造需要对方再次请求的握手回复，写完后仍等待连接请求。
CtPtr ProtocolV1::send_connect_message_reply(char tag,
                                             ceph_msg_connect_reply &reply,
                                             ceph::buffer::list &authorizer_reply) {
  ldout(cct, 20) << __func__ << dendl;
  ceph::buffer::list reply_bl;
  reply.tag = tag;
  // 回报共同支持的特性并补上本端必需位，让对端能判断缺项。
  reply.features =
      ((uint64_t)connect_msg.features & connection->policy.features_supported) |
      connection->policy.features_required;
  // 固定头注明随后认证回复所占的字节数。
  reply.authorizer_len = authorizer_reply.length();
  reply_bl.append((char *)&reply, sizeof(reply));

  ldout(cct, 10) << __func__ << " reply features 0x" << std::hex
		 << reply.features << " = (policy sup 0x"
		 << connection->policy.features_supported
		 << " & connect 0x" << (uint64_t)connect_msg.features
		 << ") | policy req 0x"
		 << connection->policy.features_required
		 << dendl;

  // 非空载荷复制到发送链后即可清空调用者的临时回复。
  if (reply.authorizer_len) {
    reply_bl.append(authorizer_reply.c_str(), authorizer_reply.length());
    authorizer_reply.clear();
  }

  // 使用重试回复专用回调，避免误发接入成功通知。
  return WRITE(reply_bl, handle_connect_message_reply_write);
}

// 回复写失败进入故障恢复，成功后沿同一流读取下一轮请求。
CtPtr ProtocolV1::handle_connect_message_reply_write(int r) {
  ldout(cct, 20) << __func__ << " r=" << r << dendl;

  if (r < 0) {
    ldout(cct, 1) << " write connect message reply failed" << dendl;
    connection->inject_delay();
    return _fault();
  }

  return CONTINUE(wait_connect_message);
}

// 持有新旧连接锁进入，有损会话换对象，可靠会话把新套接字交给旧对象。
CtPtr ProtocolV1::replace(const AsyncConnectionRef& existing,
                          ceph_msg_connect_reply &reply,
                          ceph::buffer::list &authorizer_reply) {
  ldout(cct, 10) << __func__ << " accept replacing " << existing << dendl;

  connection->inject_delay();
  // 有损旧连接直接停止，并向其分派队列提交重置通知。
  if (existing->policy.lossy) {
    // disconnect from the Connection
    ldout(cct, 1) << __func__ << " replacing on lossy channel, failing existing"
                  << dendl;
    existing->protocol->stop();
    existing->dispatch_queue->queue_reset(existing.get());
  } else {
    // 当前接入端尚未开放写入，另取旧端写锁冻结发送状态。
    ceph_assert(can_write == WriteStatus::NOWRITE);
    existing->write_lock.lock();

    ProtocolV1 *exproto = dynamic_cast<ProtocolV1 *>(existing->protocol.get());

    // reset the in_seq if this is a hard reset from peer,
    // otherwise we respect our original connection's value
    // 把对端硬重置标记带到继续存活的协议对象。
    if (is_reset_from_peer) {
      exproto->is_reset_from_peer = true;
    }

    // 先撤销新套接字的读写监听，避免交接后仍由临时连接处理。
    connection->center->delete_file_event(connection->cs.fd(),
                                          EVENT_READABLE | EVENT_WRITABLE);

    // 催交旧延迟队列中的消息，并核实临时端没有另一套延迟状态。
    if (existing->delay_state) {
      existing->delay_state->flush();
      ceph_assert(!connection->delay_state);
    }
    // 取消旧读写进度并归还半帧额度，保留可重发的消息队列。
    exproto->reset_recv_state();

    exproto->connect_msg.features = connect_msg.features;

    // 先移出新套接字并记住所属线程资源，临时连接停止时就不会关闭它。
    auto temp_cs = std::move(connection->cs);
    EventCenter *new_center = connection->center;
    Worker *new_worker = connection->worker;
    // avoid _stop shutdown replacing socket
    // queue a reset on the new connection, which we're dumping for the old
    // 停止临时连接并排入重置通知，后续使用旧连接身份。
    stop();

    connection->dispatch_queue->queue_reset(connection);
    ldout(messenger->cct, 1)
        << __func__ << " stop myself to swap existing" << dendl;
    // 替换期间允许消息入队，但禁止向旧事件中心投递新的发送任务。
    exproto->can_write = WriteStatus::REPLACING;
    exproto->replacing = true;
    exproto->write_in_progress = false;
    // 清除旧流的读取位置，将协议和连接都置为暂停状态。
    existing->state_offset = 0;
    // avoid previous thread modify event
    exproto->state = NONE;
    existing->state = AsyncConnection::STATE_NONE;
    // Discard existing prefetch buffer in `recv_buf`
    // 旧流预读数据不能沿用，新流也不能有未随套接字移交的预读字节。
    existing->recv_start = existing->recv_end = 0;
    // there shouldn't exist any buffer
    ceph_assert(connection->recv_start == connection->recv_end);

    // 将套接字绑定到异步任务，旧连接引用使协议对象在交接期间保持有效。
    auto deactivate_existing = std::bind(
        [existing, new_worker, new_center, exproto, reply,
         authorizer_reply](ConnectedSocket &cs) mutable {
          // we need to delete time event in original thread
          {
            // 在旧事件线程按连接锁、写锁的顺序回排未确认消息。
            std::lock_guard<std::mutex> l(existing->lock);
            existing->write_lock.lock();
            exproto->requeue_sent();
            // 丢弃旧流的部分编码字节，新流将按消息重新组帧。
            existing->outgoing_bl.clear();
            existing->open_write = false;
            existing->write_lock.unlock();
            // 仍处于暂停状态才关闭旧套接字和定时器，再接管新套接字。
            if (exproto->state == NONE) {
              existing->shutdown_socket();
              existing->cs = std::move(cs);
              // 随连接迁移工作线程引用、计数器和事件中心。
              existing->worker->references--;
              new_worker->references++;
              existing->logger = new_worker->get_perf_counter();
              existing->labeled_logger = new_worker->get_labeled_perf_counter();
              existing->worker = new_worker;
              existing->center = new_center;
              // 延迟分派也要改投新的事件中心。
              if (existing->delay_state)
                existing->delay_state->set_center(new_center);
            // 若等待期间旧连接已关闭，将未接管的套接字送回新线程关闭。
            } else if (exproto->state == CLOSED) {
              auto back_to_close =
                  std::bind([](ConnectedSocket &cs) mutable { cs.close(); },
                            std::move(cs));
              new_center->submit_to(new_center->get_id(),
                                    std::move(back_to_close), true);
              return;
            } else {
              // 暂停和关闭之外的状态违反交接约定。
              ceph_abort();
            }
          }

          // Before changing existing->center, it may already exists some
          // events in existing->center's queue. Then if we mark down
          // `existing`, it will execute in another thread and clean up
          // connection. Previous event will result in segment fault
          // 第二阶段在新事件中心恢复读监听，回调持有旧连接及握手回复副本。
          auto transfer_existing = [existing, exproto, reply,
                                    authorizer_reply]() mutable {
            // 再次取得连接锁，防止任务排队期间的关闭被反向覆盖。
            std::lock_guard<std::mutex> l(existing->lock);
            if (exproto->state == CLOSED) return;
            ceph_assert(exproto->state == NONE);

            // we have called shutdown_socket above
            // 旧超时已撤销，按微秒重新设置握手超时。
            ceph_assert(existing->last_tick_id == 0);
            // restart timer since we are going to re-build connection
            existing->last_connect_started = ceph::coarse_mono_clock::now();
            existing->last_tick_id = existing->center->create_time_event(
              existing->connect_timeout_us, existing->tick_handler);
            // 底层已接通，协议仍需以被动端身份完成新一轮握手。
            existing->state = AsyncConnection::STATE_CONNECTION_ESTABLISHED;
            exproto->state = ACCEPTING;

            // 先注册新套接字的读事件，再要求对方更新全局序号。
            existing->center->create_file_event(
                existing->cs.fd(), EVENT_READABLE, existing->read_handler);
            reply.global_seq = exproto->peer_global_seq;
            // 同步写完时立即运行后续节点，部分写则由连接回调接续。
            exproto->run_continuation(exproto->send_connect_message_reply(
                CEPH_MSGR_TAG_RETRY_GLOBAL, reply, authorizer_reply));
          };
          // 已在目标线程时直接恢复，否则异步转交给新事件中心。
          if (existing->center->in_thread())
            transfer_existing();
          else
            existing->center->submit_to(existing->center->get_id(),
                                        std::move(transfer_existing), true);
        },
        std::move(temp_cs));

    // 第一阶段始终异步提交到旧中心，避免在持有旧锁时内联重入。
    existing->center->submit_to(existing->center->get_id(),
                                std::move(deactivate_existing), true);
    // 释放旧端两把锁，临时端的调用链到此结束。
    existing->write_lock.unlock();
    existing->lock.unlock();
    return nullptr;
  }
  // 有损分支释放旧连接锁后沿当前对象继续接入。
  existing->lock.unlock();

  return open(reply, authorizer_reply);
}

// 生成成功回复并在信使登记连接，登记成功后才能把回复写给对端。
CtPtr ProtocolV1::open(ceph_msg_connect_reply &reply,
                       ceph::buffer::list &authorizer_reply) {
  ldout(cct, 20) << __func__ << dendl;

  // 以请求序号加一作为本轮连接序号，并保存对端全局序号。
  connect_seq = connect_msg.connect_seq + 1;
  peer_global_seq = connect_msg.global_seq;
  ldout(cct, 10) << __func__ << " accept success, connect_seq = " << connect_seq
                 << " in_seq=" << in_seq << ", sending READY" << dendl;

  // if it is a hard reset from peer, we don't need a round-trip to negotiate
  // in/out sequence
  // 对端支持重连序号且未硬重置时，需要双向交换接收进度。
  if ((connect_msg.features & CEPH_FEATURE_RECONNECT_SEQ) &&
      !is_reset_from_peer) {
    reply.tag = CEPH_MSGR_TAG_SEQ;
    wait_for_seq = true;
  } else {
    // 直接就绪路径不等待序号，按零确认上界处理重排队列并重置接收进度。
    reply.tag = CEPH_MSGR_TAG_READY;
    wait_for_seq = false;
    out_seq = discard_requeued_up_to(out_seq, 0);
    is_reset_from_peer = false;
    in_seq = 0;
  }

  // send READY reply
  // 回复公布本端能力、新全局序号和推进后的会话序号。
  reply.features = connection->policy.features_supported;
  reply.global_seq = messenger->get_global_seq();
  reply.connect_seq = connect_seq;
  reply.flags = 0;
  reply.authorizer_len = authorizer_reply.length();
  // 由服务端策略决定双方是否按有损模式传输。
  if (connection->policy.lossy) {
    reply.flags = reply.flags | CEPH_MSG_CONNECT_LOSSY;
  }

  // 本地编码和签名只使用双方共同支持的特性。
  connection->set_features((uint64_t)reply.features &
                           (uint64_t)connect_msg.features);
  ldout(cct, 10) << __func__ << " accept features "
                 << connection->get_features()
		 << " authorizer_protocol "
		 << connect_msg.authorizer_protocol << dendl;

  // 结合本轮认证方法、会话密钥及特性安装消息处理器。
  session_security.reset(
    get_auth_session_handler(cct, auth_meta->auth_method,
			     auth_meta->session_key,
			     connection->get_features()));

  ceph::buffer::list reply_bl;
  // 固定回复在前，认证数据和可选接收序号按顺序紧随其后。
  reply_bl.append((char *)&reply, sizeof(reply));

  if (reply.authorizer_len) {
    reply_bl.append(authorizer_reply.c_str(), authorizer_reply.length());
  }

  // 序号协商时主动附上本端已接收上界，让对方裁剪重发队列。
  if (reply.tag == CEPH_MSGR_TAG_SEQ) {
    uint64_t s = in_seq;
    reply_bl.append((char *)&s, sizeof(s));
  }

  // 登记需要信使锁，先放开连接锁，替换标记在登记返回前保留。
  connection->lock.unlock();
  // Because "replacing" will prevent other connections preempt this addr,
  // it's safe that here we don't acquire Connection's lock
  // 信使在表锁下裁决同地址竞争，匿名有损连接另行登记。
  ssize_t r = messenger->accept_conn(connection);

  connection->inject_delay();

  // 重新持锁并结束替换窗口，检查登记结果和本地状态。
  connection->lock.lock();
  replacing = false;
  // 同地址已被其他连接占用时不发送成功回复。
  if (r < 0) {
    ldout(cct, 1) << __func__ << " existing race replacing process for addr = "
                  << connection->peer_addrs->legacy_addr()
                  << " just fail later one(this)" << dendl;
    ldout(cct, 10) << "accept fault after register" << dendl;
    connection->inject_delay();
    return _fault();
  }
  // 登记期间若已被关闭或暂停，需要撤销刚完成的登记。
  if (state != ACCEPTING_WAIT_CONNECT_MSG_AUTH) {
    ldout(cct, 1) << __func__
                  << " state changed while accept_conn, it must be mark_down"
                  << dendl;
    ceph_assert(state == CLOSED || state == NONE);
    ldout(cct, 10) << "accept fault after register" << dendl;
    messenger->unregister_conn(connection);
    connection->inject_delay();
    return _fault();
  }

  // 登记仍有效才写出成功回复，完成回调决定是否还等对端序号。
  return WRITE(reply_bl, handle_ready_connect_message_reply_write);
}

// 成功回复写失败时不发接入通知，写完后才通知两类分派路径。
CtPtr ProtocolV1::handle_ready_connect_message_reply_write(int r) {
  ldout(cct, 20) << __func__ << " r=" << r << dendl;

  if (r < 0) {
    ldout(cct, 1) << __func__ << " write ready connect message reply failed"
                  << dendl;
    return _fault();
  }

  // notify
  // 先排入普通接入通知，再调用快速接入回调，此时可能尚未完成序号交换。
  connection->dispatch_queue->queue_accept(connection);
  messenger->ms_deliver_handle_fast_accept(connection);
  once_ready = true;

  // 记录已处理接入请求，区别于可以直接丢弃的早期接入故障。
  state = ACCEPTING_HANDLED_CONNECT_MSG;

  // 协商了序号就继续等对端上界，否则立即收尾。
  if (wait_for_seq) {
    return wait_seq();
  }

  return server_ready();
}

// 在读取普通标签之前先消费客户端回传的八字节序号。
CtPtr ProtocolV1::wait_seq() {
  ldout(cct, 20) << __func__ << dendl;

  return READ(sizeof(uint64_t), handle_seq);
}

// 读取失败走故障恢复，成功则依据对端上界跳过已收到的重发项。
CtPtr ProtocolV1::handle_seq(char *buffer, int r) {
  ldout(cct, 20) << __func__ << " r=" << r << dendl;

  if (r < 0) {
    ldout(cct, 1) << __func__ << " read ack seq failed" << dendl;
    return _fault();
  }

  uint64_t newly_acked_seq = *(uint64_t *)buffer;
  ldout(cct, 2) << __func__ << " accept get newly_acked_seq " << newly_acked_seq
                << dendl;
  // 保存裁剪后的发送基值，下一条出队消息会在此基础上递增。
  out_seq = discard_requeued_up_to(out_seq, newly_acked_seq);

  return server_ready();
}

// 被动端握手收尾，清除请求副本后进入公共收发入口。
CtPtr ProtocolV1::server_ready() {
  ldout(cct, 20) << __func__ << " session_security is "
		 << session_security
		 << dendl;

  ldout(cct, 20) << __func__ << " accept done" << dendl;
  connect_msg = {};

  // 已有延迟分派状态时需确认其可以接收新消息。
  if (connection->delay_state) {
    ceph_assert(connection->delay_state->ready());
  }

  return ready();
}
