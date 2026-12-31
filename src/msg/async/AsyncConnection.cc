// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 UnitedStack <haomai@unitedstack.com>
 *
 * Author: Haomai Wang <haomaiwang@gmail.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "AsyncConnection.h"

#include <atomic>
#include <fmt/core.h>

#include <unistd.h>

#include "common/ceph_strings.h"
#include "common/ceph_time.h"
#include "common/iso_8601.h"
#include "common/tcp_info.h"
#include "include/Context.h"
#include "include/msgr.h"
#include "include/random.h"
#include "common/errno.h"
#include "AsyncMessenger.h"

#include "ProtocolV1.h"
#include "ProtocolV2.h"

#include "messages/MOSDOp.h"
#include "messages/MOSDOpReply.h"
#include "common/EventTrace.h"

// Constant to limit starting sequence number to 2^31.  Nothing special about it, just a big number.  PLR
#define SEQ_MASK  0x7fffffff

#define dout_subsys ceph_subsys_ms
#undef dout_prefix
#define dout_prefix _conn_prefix(_dout)
std::ostream& AsyncConnection::_conn_prefix(std::ostream *_dout) {
  return *_dout << "-- " << async_msgr->get_myaddrs() << " >> "
		<< *peer_addrs << " conn(" << this
		<< (msgr2 ? " msgr2=" : " legacy=")
		<< protocol.get()
		<< " " << ceph_con_mode_name(protocol->auth_meta->con_mode)
                << " :" << port
                << " s=" << get_state_name(state)
                << " l=" << policy.lossy
                << ").";
}

// Notes:
// 1. Don't dispatch any event when closed! It may cause AsyncConnection alive even if AsyncMessenger dead

// 即使配置的预读量很小，也至少一次请求 512 字节。
const uint32_t AsyncConnection::TCP_PREFETCH_MIN_SIZE = 512;

// 协议退避或限流定时器到期后，用事件编号恢复连接。
class C_time_wakeup : public EventCallback {
  // 持有连接直到回调对象在清理阶段被释放。
  AsyncConnectionRef conn;

 public:
  explicit C_time_wakeup(AsyncConnectionRef c): conn(c) {}
  void do_request(uint64_t fd_or_id) override {
    // 先从待取消集合摘除本次事件，再重新推进连接。
    conn->wakeup_from(fd_or_id);
  }
};

// 可读通知和主动投递的建连任务共用这个回调。
class C_handle_read : public EventCallback {
  // 即使地址表已移除连接，排队期间仍有引用维持其生命期。
  AsyncConnectionRef conn;

 public:
  explicit C_handle_read(AsyncConnectionRef c): conn(c) {}
  void do_request(uint64_t fd_or_id) override {
    // 由当前状态判断要检查建连结果还是接着读数据。
    conn->process();
  }
};

// 把套接字可写或协议主动请求写出的事件交给同一入口。
class C_handle_write : public EventCallback {
  // 工作线程取到事件时仍需访问连接的协议队列。
  AsyncConnectionRef conn;

 public:
  explicit C_handle_write(AsyncConnectionRef c): conn(c) {}
  void do_request(uint64_t fd) override {
    // 写事件还负责检查平滑关闭的排空条件。
    conn->handle_write();
  }
};

// 将缓冲区写空后的协议续步与普通可写事件分开。
class C_handle_write_callback : public EventCallback {
  // 回调可能晚于注销执行，因此保留连接引用。
  AsyncConnectionRef conn;

public:
  explicit C_handle_write_callback(AsyncConnectionRef c) : conn(c) {}
  // 实际执行时再次检查写回调是否已被撤销。
  void do_request(uint64_t fd) override { conn->handle_write_callback(); }
};

// 停止时只投递一次，让先前排队的事件先使用各自的处理器。
class C_clean_handler : public EventCallback {
  // 清理其他处理器时由这个引用托住连接。
  AsyncConnectionRef conn;
 public:
  explicit C_clean_handler(AsyncConnectionRef c): conn(c) {}
  void do_request(uint64_t id) override {
    // 先解除套接字和常驻回调，再销毁这次清理任务自身。
    conn->cleanup();
    delete this;
  }
};

// 超时检查独立于协议退避，触发时根据连接阶段选择期限。
class C_tick_wakeup : public EventCallback {
  // 定时处理器随连接清理一起释放。
  AsyncConnectionRef conn;

 public:
  explicit C_tick_wakeup(AsyncConnectionRef c): conn(c) {}
  void do_request(uint64_t fd_or_id) override {
    // 传入本次到期编号，后续定时安排由连接决定。
    conn->tick(fd_or_id);
  }
};


// 将一个分发编号、一个网络工作者和一个协议实例关联起来。
AsyncConnection::AsyncConnection(CephContext *cct, AsyncMessenger *m, DispatchQueue *q,
                                 Worker *w, bool m2, bool local)
  : Connection(cct, m),
    // 每个连接单独领取分发编号，停用时可按此编号丢弃排队消息。
    delay_state(NULL), async_msgr(m), conn_id(q->get_id()),
    logger(w->get_perf_counter()),
    labeled_logger(w->get_labeled_perf_counter()),
    state(STATE_NONE), port(-1),
    dispatch_queue(q), recv_buf(NULL),
    // 配置决定单次预读字节数，缓冲区按这个窗口的两倍分配。
    recv_max_prefetch(std::max<int64_t>(msgr->cct->_conf->ms_tcp_prefetch_max_size, TCP_PREFETCH_MIN_SIZE)),
    recv_start(0), recv_end(0),
    last_active(ceph::coarse_mono_clock::now()),
    // 将三个以秒配置的期限换算成事件中心使用的微秒。
    connect_timeout_us(cct->_conf->ms_connection_ready_timeout*1000*1000),
    inactive_timeout_us(cct->_conf->ms_connection_idle_timeout*1000*1000),
    stall_timeout_us(cct->_conf->ms_connection_stall_timeout*1000*1000),
    msgr2(m2), state_offset(0),
    worker(w), center(&w->center),read_buffer(nullptr)
{
#ifdef UNIT_TESTS_BUILT
  this->interceptor = m->interceptor;
#endif
  // 常驻处理器各自持有连接引用，停止后由 cleanup 统一拆除。
  read_handler = new C_handle_read(this);
  write_handler = new C_handle_write(this);
  // 写完成单独投递，以免在发送路径持有写锁时重入协议。
  write_callback_handler = new C_handle_write_callback(this);
  // 分开管理协议重试唤醒与连接超时检查。
  wakeup_handler = new C_time_wakeup(this);
  tick_handler = new C_tick_wakeup(this);
  // double recv_max_prefetch see "read_until"
  // 短读不足一个窗口时，尾部仍容得下一次完整预读。
  recv_buf = new char[2*recv_max_prefetch];
  // 回环即使传入第二版标志也优先选用本地专用协议。
  if (local) {
    protocol = std::unique_ptr<Protocol>(new LoopbackProtocolV1(this));
  // 网络连接按选中的目标或监听地址类型确定握手格式。
  } else if (m2) {
    protocol = std::unique_ptr<Protocol>(new ProtocolV2(this));
  } else {
    protocol = std::unique_ptr<Protocol>(new ProtocolV1(this));
  }
  logger->inc(l_msgr_created_connections);
  ldout(async_msgr->cct, 20) << " con" << dendl;
}

// 最后一个引用消失时释放连接私有的预读内存。
AsyncConnection::~AsyncConnection()
{
  ldout(async_msgr->cct, 20) << " des" << dendl;
  if (recv_buf)
    delete[] recv_buf;
  ceph_assert(!delay_state);
}

int AsyncConnection::get_con_mode() const
{
  return protocol->get_con_mode();
}

bool AsyncConnection::is_msgr2() const
{
  return protocol->proto_type == 2;
}

void AsyncConnection::maybe_start_delay_thread()
{
  if (!delay_state) {
    async_msgr->cct->_conf.with_val<std::string>(
      "ms_inject_delay_type",
      [this](const std::string& s) {
	if (s.find(ceph_entity_type_name(peer_type)) != std::string::npos) {
	  ldout(msgr->cct, 1) << __func__ << " setting up a delay queue"
			      << dendl;
	  delay_state = new DelayedDelivery(async_msgr, center, dispatch_queue,
					    conn_id);
	}
      });
  }
}


// 尽量同步满足协议的定长读取，只有短读才留下续读现场。
ssize_t AsyncConnection::read(unsigned len, char *buffer,
                              std::function<void(char *, ssize_t)> callback) {
  ldout(async_msgr->cct, 20) << __func__
                             << (pendingReadLen ? " continue" : " start")
                             << " len=" << len << dendl;
  // 返回零表示已经读满，负值由当前调用者立即处理。
  ssize_t r = read_until(len, buffer);
  // 仍缺数据时保存原请求，等待下一次可读事件。
  if (r > 0) {
    readCallback = callback;
    // 续读仍传总长度，已完成部分由 state_offset 单独记录。
    pendingReadLen = len;
    read_buffer = buffer;
  }
  return r;
}

// Because this func will be called multi times to populate
// the needed buffer, so the passed in bufferptr must be the same.
// Normally, only "read_message" will pass existing bufferptr in
//
// And it will uses readahead method to reduce small read overhead,
// "recv_buf" is used to store read buffer
//
// return the remaining bytes, 0 means this buffer is finished
// else return < 0 means error
// 先消费预读余量，再按剩余字节数选择直读或继续预读。
ssize_t AsyncConnection::read_until(unsigned len, char *p)
{
  ldout(async_msgr->cct, 25) << __func__ << " len is " << len << " state_offset is "
                             << state_offset << dendl;

  if (async_msgr->cct->_conf->ms_inject_socket_failures && cs) {
    if (rand() % async_msgr->cct->_conf->ms_inject_socket_failures == 0) {
      ldout(async_msgr->cct, 0) << __func__ << " injecting socket failure" << dendl;
      cs.shutdown();
    }
  }

  ssize_t r = 0;
  // 跨事件续读时扣除已经复制到调用方缓冲区的部分。
  uint64_t left = len - state_offset;
  // 上次多读的字节属于本次请求的开头，优先使用它们。
  if (recv_end > recv_start) {
    // 只取所需长度，后续协议字段仍留在预读窗口中。
    uint64_t to_read = std::min<uint64_t>(recv_end - recv_start, left);
    memcpy(p, recv_buf+recv_start, to_read);
    // 消费游标和本次请求的缺口按相同字节数推进。
    recv_start += to_read;
    left -= to_read;
    ldout(async_msgr->cct, 25) << __func__ << " got " << to_read << " in buffer "
                               << " left is " << left << " buffer still has "
                               << recv_end - recv_start << dendl;
    // 已从缓存读满时清零本次进度，保留窗口内剩余字节。
    if (left == 0) {
      state_offset = 0;
      return 0;
    }
    // 缓存用尽后，套接字数据应接在刚复制的内容后面。
    state_offset += to_read;
  }

  // 只有预读余量用完才把窗口恢复到起点。
  recv_end = recv_start = 0;
  /* nothing left in the prefetch buffer */
  // 大于一个窗口的请求直接写入目标，省去中间复制。
  if (left > (uint64_t)recv_max_prefetch) {
    /* this was a large read, we don't prefetch for these */
    do {
      // 每轮从上轮结束位置续写，直到读满、报错或暂时无数据。
      r = read_bulk(p+state_offset, left);
      ldout(async_msgr->cct, 25) << __func__ << " read_bulk left is " << left << " got " << r << dendl;
      // 底层关闭和不可恢复错误都使本轮读取失败。
      if (r < 0) {
        ldout(async_msgr->cct, 1) << __func__ << " read failed" << dendl;
        return -1;
      // 恰好填满时重置偏移，让下一次请求从头开始。
      } else if (r == static_cast<int>(left)) {
        state_offset = 0;
        return 0;
      }
      // 短读保留实际进度，零进度时退出循环等待事件。
      state_offset += r;
      left -= r;
    } while (r > 0);
  } else {
    do {
      // 小请求每轮都尝试读取整个窗口，追加到已有短读数据之后。
      r = read_bulk(recv_buf+recv_end, recv_max_prefetch);
      ldout(async_msgr->cct, 25) << __func__ << " read_bulk recv_end is " << recv_end
                                 << " left is " << left << " got " << r << dendl;
      // 预读失败时将错误交还协议，不能把残缺字段当成完整输入。
      if (r < 0) {
        ldout(async_msgr->cct, 1) << __func__ << " read failed" << dendl;
        return -1;
      }
      // 记录所有读入字节，包括超出本次请求的部分。
      recv_end += r;
      // 最后一轮补足缺口时，一次复制本轮累计需要的全部字节。
      if (r >= static_cast<int>(left)) {
        // 消费边界按原请求减去此前已填长度计算，余量留给下次。
        recv_start = len - state_offset;
        memcpy(p+state_offset, recv_buf, recv_start);
        state_offset = 0;
        return 0;
      }
      // 下一轮只需比较尚未凑齐的字节数。
      left -= r;
    } while (r > 0);
    // 暂不可读时把已有数据全部交给调用方，以偏移记录进度。
    memcpy(p+state_offset, recv_buf, recv_end-recv_start);
    state_offset += (recv_end - recv_start);
    recv_end = recv_start = 0;
  }
  ldout(async_msgr->cct, 25) << __func__ << " need len " << len << " remaining "
                             << len - state_offset << " bytes" << dendl;
  // 正值让上层挂起本次读取，等待后续事件。
  return len - state_offset;
}

/* return -1 means `fd` occurs error or closed, it should be closed
 * return 0 means EAGAIN or EINTR */
// 把套接字返回值转换为上层循环使用的进度、暂停和失败三种结果。
ssize_t AsyncConnection::read_bulk(char *buf, unsigned len)
{
  ssize_t nread;
  if (unlikely(inject_blackhole())) {
    return 0;  // as if nothing had arrived
  }
 again:
  // 每次中断后仍使用原缓冲区和长度重试。
  nread = cs.read(buf, len);
  if (nread < 0) {
    // 暂时无数据转换为零进度，由事件循环等待下次可读。
    if (nread == -EAGAIN) {
      nread = 0;
    // 信号中断直接重试，不把它上报为断连。
    } else if (nread == -EINTR) {
      goto again;
    } else {
      ldout(async_msgr->cct, 1) << __func__ << " reading from fd=" << cs.fd()
                          << " : "<< nread << " " << strerror(nread) << dendl;
      return -1;
    }
  // 底层读取返回零表示对端关闭，不能按暂时无数据处理。
  } else if (nread == 0) {
    ldout(async_msgr->cct, 1) << __func__ << " peer close file descriptor "
                              << cs.fd() << dendl;
    return -1;
  }
  return nread;
}

// 把协议输出追加到已有字节之后，尝试立即交给网络后端。
ssize_t AsyncConnection::write(ceph::buffer::list &bl,
                               std::function<void(ssize_t)> callback,
                               bool more) {

    // 写锁覆盖追加、试发和登记回调，避免协议写事件看到不完整状态。
    std::unique_lock<std::mutex> l(write_lock);
    // 转移缓冲链所有权，原先没写完的前缀仍排在最前。
    outgoing_bl.claim_append(bl);
    // 向后端透传是否还有后续数据的提示。
    ssize_t r = _try_send(more);
    // 仅返回正数时保存回调，同步完成或失败由调用者接手。
    if (r > 0) {
      writeCallback = std::move(callback);
    }
    return r;
}

// return the remaining bytes, it may larger than the length of ptr
// else return < 0 means error
// 依据发送后剩余的字节维护可写监听，协议确认另行处理。
ssize_t AsyncConnection::_try_send(bool more)
{
  if (async_msgr->cct->_conf->ms_inject_socket_failures && cs) {
    if (rand() % async_msgr->cct->_conf->ms_inject_socket_failures == 0) {
      ldout(async_msgr->cct, 0) << __func__ << " injecting socket failure" << dendl;
      cs.shutdown();
    }
  }

  // 文件事件的增删必须在当前连接所属的事件线程内完成。
  ceph_assert(center->in_thread());
  ldout(async_msgr->cct, 25) << __func__ << " cs.send " << outgoing_bl.length()
                             << " bytes" << dendl;
  // network block would make ::send return EAGAIN, that would make here looks
  // like do not call cs.send() and r = 0
  ssize_t r = 0;
  if (likely(!inject_network_congestion()) && likely(!inject_blackhole())) {
    // 后端消耗已发送的前缀，输出链只留下还要重试的字节。
    r = cs.send(outgoing_bl, more);
  }
  // 负错误直接交给协议故障路径，不作为可写等待处理。
  if (r < 0) {
    ldout(async_msgr->cct, 1) << __func__ << " send error: " << cpp_strerror(r) << dendl;
    return r;
  }

  ldout(async_msgr->cct, 10) << __func__ << " sent bytes " << r
                             << " remaining bytes " << outgoing_bl.length() << dendl;

  // 首次出现积压才注册可写通知，后续短写沿用同一监听。
  if (!open_write && is_queued()) {
    center->create_file_event(cs.fd(), EVENT_WRITABLE, write_handler);
    open_write = true;
  }

  // 输出链排空后撤销可写监听，避免空闲连接反复被唤醒。
  if (open_write && !is_queued()) {
    center->delete_file_event(cs.fd(), EVENT_WRITABLE);
    open_write = false;
    // 已有挂起的写操作时，另投事件恢复协议步骤。
    if (writeCallback) {
      center->dispatch_event_external(write_callback_handler);
    }
  }

  // 返回的是积压字节总数，可能包含上次调用的剩余部分。
  return outgoing_bl.length();
}

void AsyncConnection::inject_delay() {
  if (async_msgr->cct->_conf->ms_inject_internal_delays) {
    ldout(async_msgr->cct, 10) << __func__ << " sleep for " <<
      async_msgr->cct->_conf->ms_inject_internal_delays << dendl;
    utime_t t;
    t.set_from_double(async_msgr->cct->_conf->ms_inject_internal_delays);
    t.sleep();
  }
}

bool AsyncConnection::inject_network_congestion() const {
  return (async_msgr->cct->_conf->ms_inject_network_congestion > 0 &&
	  rand() % async_msgr->cct->_conf->ms_inject_network_congestion != 0);
}

// Freeze the next lossless OSD connection that does I/O once the option is
// set: it stays open but reads and writes nothing, like a stalled TCP flow.
// Only one connection per process is frozen until the option is cleared, so
// the reconnect that follows a reset works normally.
static std::atomic<bool> blackhole_claimed{false};

bool AsyncConnection::inject_blackhole() {
  if (blackholed) {
    return true;
  }
  if (!async_msgr->cct->_conf->ms_inject_blackhole_lossless) {
    blackhole_claimed = false;
    return false;
  }
  if (policy.lossy || get_peer_type() != CEPH_ENTITY_TYPE_OSD ||
      !is_connected() || blackhole_claimed.exchange(true)) {
    return false;
  }
  ldout(async_msgr->cct, 0) << __func__ << " freezing connection to "
                            << get_peer_addrs() << dendl;
  blackholed = true;
  return true;
}

// 事件线程按传输阶段接续工作，握手和解帧交由协议状态机。
void AsyncConnection::process() {
  // 与超时和主动停止互斥地检查状态并访问续读现场。
  std::lock_guard<std::mutex> l(lock);
  // 事件处理起点用于空闲检测，不能据此推断收到消息确认。
  last_active = ceph::coarse_mono_clock::now();
  recv_start_time = ceph::mono_clock::now();

  ldout(async_msgr->cct, 20) << __func__ << dendl;

  switch (state) {
    // 尚未启动的连接没有协议步骤可推进。
    case STATE_NONE: {
      ldout(async_msgr->cct, 20) << __func__ << " enter none state" << dendl;
      return;
    }
    // 忽略关闭前已排入事件中心的迟到通知。
    case STATE_CLOSED: {
      ldout(async_msgr->cct, 20) << __func__ << " socket closed" << dendl;
      return;
    }
    case STATE_CONNECTING: {
      // 只接受入站连接的策略不应进入主动拨号分支。
      ceph_assert(!policy.server);

      // clear timer (if any) since we are connecting/re-connecting
      // 重连前取消上一轮检查，避免旧期限作用于新套接字。
      if (last_tick_id) {
        center->delete_time_event(last_tick_id);
      }
      // 从本次尝试开始计算协议就绪期限。
      last_connect_started = ceph::coarse_mono_clock::now();
      last_tick_id = center->create_time_event(
          connect_timeout_us, tick_handler);

      // 若仍持有旧端点，先撤销两类监听再关闭，避免描述符复用后误触发。
      if (cs) {
        center->delete_file_event(cs.fd(), EVENT_READABLE | EVENT_WRITABLE);
        cs.close();
      }
      blackholed = false;

      SocketOptions opts;
      // 默认沿用信使指定的套接字优先级。
      opts.priority = async_msgr->get_socket_priority();
      // 配置开启且两端都是监视器时才改用低延迟优先级。
      if (async_msgr->cct->_conf->mon_use_min_delay_socket) {
          if (async_msgr->get_mytype() == CEPH_ENTITY_TYPE_MON &&
              peer_is_mon()) {
            opts.priority = SOCKET_PRIORITY_MIN_DELAY;
          }
      }
      // 以本端首地址提供绑定信息，实际拨号使用单独选出的目标。
      opts.connect_bind_addr = msgr->get_myaddrs().front();
      // 由所属工作者创建套接字，非负返回仍需检查连接进度。
      ssize_t r = worker->connect(target_addr, opts, &cs);
      // 立即失败时由协议按策略决定停止、待机或重试。
      if (r < 0) {
        protocol->fault();
        return;
      }

      // 先布置可读监听，再直接落入下一分支检查非阻塞建连结果。
      center->create_file_event(cs.fd(), EVENT_READABLE, read_handler);
      state = STATE_CONNECTING_RE;
    }
    case STATE_CONNECTING_RE: {
      // 负值表示失败，零表示仍在进行，正值才可开始协议握手。
      ssize_t r = cs.is_connected();
      if (r < 0) {
        ldout(async_msgr->cct, 1) << __func__ << " reconnect failed to "
                                  << target_addr << dendl;
        // 明确拒绝时额外排入拒绝通知，让分发线程告知上层。
        if (r == -ECONNREFUSED) {
          ldout(async_msgr->cct, 2)
              << __func__ << " connection refused!" << dendl;
          dispatch_queue->queue_refused(this);
        }
        // 所有建连检查错误都要进入协议故障路径。
        protocol->fault();
        return;
      // 尚未完成时退出本轮，等待后端通知后再次查询。
      } else if (r == 0) {
        ldout(async_msgr->cct, 10)
            << __func__ << " nonblock connect inprogress" << dendl;
        // 需要可写通知的后端此时仍用读处理器继续建连检查。
        if (async_msgr->get_stack()->nonblock_connect_need_writable_event()) {
          center->create_file_event(cs.fd(), EVENT_WRITABLE,
                                    read_handler);
        }
        logger->tinc(l_msgr_running_recv_time,
               ceph::mono_clock::now() - recv_start_time);
        return;
      }

      // 建连完成后移除临时监听，正常发送积压时再注册写处理器。
      center->delete_file_event(cs.fd(), EVENT_WRITABLE);
      ldout(async_msgr->cct, 10)
          << __func__ << " connect successfully, ready to send banner" << dendl;
      // 这里只标记套接字已连通，协议仍需交换握手信息。
      state = STATE_CONNECTION_ESTABLISHED;
      break;
    }

    case STATE_ACCEPTING: {
      // 入站套接字已经连通，注册可读事件后即可推进服务端握手。
      center->create_file_event(cs.fd(), EVENT_READABLE, read_handler);
      state = STATE_CONNECTION_ESTABLISHED;
      // 仅在当前能判定双方都是监视器且配置开启时调整已接收端点。
      if (async_msgr->cct->_conf->mon_use_min_delay_socket) {
        if (async_msgr->get_mytype() == CEPH_ENTITY_TYPE_MON &&
            peer_is_mon()) {
          cs.set_priority(cs.fd(), SOCKET_PRIORITY_MIN_DELAY,
                          target_addr.get_family());
        }
      }
      break;
    }

    case STATE_CONNECTION_ESTABLISHED: {
      // 有未读完的字段时优先续读，避免协议把剩余字节当成下一字段。
      if (pendingReadLen) {
        // 复用原始目标和总长度，偏移量由定长读取函数维护。
        ssize_t r = read(*pendingReadLen, read_buffer, readCallback);
        // 读满或失败都要先撤销挂起标记，回调可能立即发起下一次读取。
        if (r <= 0) { // read all bytes, or an error occured
          pendingReadLen.reset();
          // 暂存旧指针后清空成员，避免覆盖回调登记的新目标。
          char *buf_tmp = read_buffer;
          read_buffer = nullptr;
          // 将零或负值交给原协议步骤，仍缺字节时则保留现场。
          readCallback(buf_tmp, r);
        }
	logger->tinc(l_msgr_running_recv_time,
	    ceph::mono_clock::now() - recv_start_time);
        // 续读路径由回调接管，本轮不再重复调用协议读入口。
        return;
      }
      break;
    }
  }

  // 建连后从这里推进握手或读帧，正在排空的状态也会越过上面的分支进入协议读入口。
  protocol->read_event();

  logger->tinc(l_msgr_running_recv_time,
               ceph::mono_clock::now() - recv_start_time);
}

// 查询协议的可写状态，套接字建连本身不足以证明会话就绪。
bool AsyncConnection::is_connected() {
  return protocol->is_connected();
}

// 初始化主动连接的对端身份、策略和本次拨号目标。
void AsyncConnection::connect(const entity_addrvec_t &addrs, int type,
                              entity_addr_t &target) {

  // 在连接锁内填齐握手需要的字段，再安排事件线程接手。
  std::lock_guard<std::mutex> l(lock);
  set_peer_type(type);
  // 完整地址向量用于标识对端，实际拨号只使用其中一个地址。
  set_peer_addrs(addrs);
  // 按对端实体类型取得本连接适用的策略。
  policy = msgr->get_policy(type);
  target_addr = target;
  // 首次连接与协议重新发起连接共用同一调度入口。
  _connect();
}

// 准备主动握手状态，实际创建套接字留给事件线程。
void AsyncConnection::_connect()
{
  ldout(async_msgr->cct, 10) << __func__ << dendl;

  state = STATE_CONNECTING;
  // 先初始化协议自己的起始状态，读事件才能选择客户端握手。
  protocol->connect();
  // rescheduler connection in order to avoid lock dep
  // may called by external thread(send_message)
  // 外部发送线程可以发起建连，无需同步等待网络结果。
  center->dispatch_event_external(read_handler);
}

// 接管监听器交出的端点，安排被动握手。
void AsyncConnection::accept(ConnectedSocket socket,
			     const entity_addr_t &listen_addr,
			     const entity_addr_t &peer_addr)
{
  ldout(async_msgr->cct, 10) << __func__ << " sd=" << socket.fd()
			     << " listen_addr " << listen_addr
			     << " peer_addr " << peer_addr << dendl;
  // 接收路径必须已经取得有效描述符。
  ceph_assert(socket.fd() >= 0);

  // 在连接锁内转移端点，防止状态切换看到尚未填齐的地址。
  std::lock_guard<std::mutex> l(lock);
  cs = std::move(socket);
  blackholed = false;
  // 记录监听地址以便随后按地址族筛选对端通告。
  socket_addr = listen_addr;
  // 握手前暂用套接字来源地址，对端可能另有监听地址。
  target_addr = peer_addr; // until we know better
  state = STATE_ACCEPTING;
  // 让协议从服务端起始状态处理下一次读事件。
  protocol->accept();
  // rescheduler connection in order to avoid lock dep
  // 将监听线程收到的连接交给选定工作者继续推进。
  center->dispatch_event_external(read_handler);
}

// 消费发送请求，在本地分发与网络协议队列之间选择路径。
int AsyncConnection::send_msg(MessageRef&& m)
{
  FUNCTRACE(async_msgr->cct);

  lgeneric_subdout(async_msgr->cct, ms,
		   1) << "-- " << async_msgr->get_myaddrs() << " --> "
		      << get_peer_addrs() << " -- "
		      << *m << " -- " << m << " con "
		      << this
		      << dendl;

  // 正在排空时拒绝新消息，以免延长关闭过程。
  if (unlikely(state == STATE_SHUTTING_DOWN)) {
    ldout(async_msgr->cct, 10) << __func__ << " cannot send as connection is shutdown or closed" << dendl;
    return -ESHUTDOWN;
  }

  if (is_blackhole()) {
    lgeneric_subdout(async_msgr->cct, ms, 0) << __func__ << ceph_entity_type_name(peer_type)
      << " blackhole " << *m << dendl;
    return 0;
  }

  // optimistic think it's ok to encode(actually may broken now)
  // 只有消息未指定优先级时才采用信使默认值。
  if (!m->get_priority())
    m->set_priority(async_msgr->get_default_send_priority());

  // 编码或本地投递前补齐来源身份和消息关联的连接。
  m->get_header().src = async_msgr->get_myname();
  m->set_connection(this);

#if defined(WITH_EVENTTRACE)
  if (m->get_type() == CEPH_MSG_OSD_OP)
    OID_EVENT_TRACE_WITH_MSG(m, "SEND_MSG_OSD_OP_BEGIN", true);
  else if (m->get_type() == CEPH_MSG_OSD_OPREPLY)
    OID_EVENT_TRACE_WITH_MSG(m, "SEND_MSG_OSD_OPREPLY_BEGIN", true);
#endif

  // 回环路径直接交给本地投递线程，无需编码网络帧。
  if (is_loopback) { //loopback connection
    ldout(async_msgr->cct, 20) << __func__ << " " << *m << " local" << dendl;
    // 用写锁串行化回环可写检查与协议停止。
    std::lock_guard<std::mutex> l(write_lock);
    if (protocol->is_connected()) {
      // 本地队列接管消息，业务分发在稍后执行。
      dispatch_queue->local_delivery(std::move(m), m->get_priority());
    } else {
      ldout(async_msgr->cct, 10) << __func__ << " loopback connection closed."
                                 << " Drop message " << m << dendl;
    }
    // 回环已关时消息被丢弃也返回零，因此零不能证明实际投递。
    return 0;
  }

  // we don't want to consider local message here, it's too lightweight which
  // may disturb users
  logger->inc(l_msgr_send_messages);

  // 网络协议接管消息并自行决定排队和唤醒时机，此处不等待确认。
  protocol->send_message(std::move(m));
  return 0;
}

// 从第二版握手通告中推断入站连接后续可用的重连地址。
entity_addr_t AsyncConnection::_infer_target_addr(const entity_addrvec_t& av)
{
  // pick the first addr of the same address family as socket_addr.  it could be
  // an any: or v2: addr, we don't care.  it should not be a v1 addr.
  // 按通告顺序查找，跳过旧版端点，允许通用类型地址。
  for (auto& i : av.v) {
    if (i.is_legacy()) {
      continue;
    }
    // 用本端监听地址族约束候选，首个匹配即可返回。
    if (i.get_family() == socket_addr.get_family()) {
      ldout(async_msgr->cct,10) << __func__ << " " << av << " -> " << i << dendl;
      return i;
    }
  }
  ldout(async_msgr->cct,10) << __func__ << " " << av << " -> nothing to match "
			    << socket_addr << dendl;
  // 没有合适候选时以空地址表示无法推断。
  return {};
}

// 协议已决定如何处置消息，这里只重置失效传输的现场。
void AsyncConnection::fault()
{
  // 撤销旧套接字的定时和文件事件，并清除写监听标志。
  shutdown_socket();
  open_write = false;

  // queue delayed items immediately
  if (delay_state)
    delay_state->flush();

  // 旧流的预读、半个字段和已编码输出都不能拼接到新流。
  recv_start = recv_end = 0;
  state_offset = 0;
  outgoing_bl.clear();
}

// 协议停止时撤销分发任务和登记关系，延后销毁事件处理器。
void AsyncConnection::_stop() {
  // 撤销未执行的写完成通知，避免停止后恢复旧协议步骤。
  writeCallback = {};
  // 按连接编号移除仍在普通分发队列里的消息并归还限流额度。
  dispatch_queue->discard_queue(conn_id);
  // 只登记待回收引用，避免持连接锁反向获取信使主锁。
  async_msgr->unregister_conn(this);
  // 归还选取工作者时增加的负载计数。
  worker->release_worker();

  // 先标记关闭，使在清理之前运行的读事件能够直接退出。
  state = STATE_CLOSED;
  open_write = false;

  state_offset = 0;
  // Make sure in-queue events will been processed
  // 让一次性回调持有连接，等先前排队的事件处理后再拆除常驻回调。
  center->dispatch_event_external(EventCallbackRef(new C_clean_handler(this)));
}

// 这里只计未写出的字节，协议另有待编码和待确认队列。
bool AsyncConnection::is_queued() const {
  return outgoing_bl.length();
}

// 在释放描述符前取消所有与本轮传输关联的事件。
void AsyncConnection::shutdown_socket() {
  // 逐一撤销协议退避和限流定时器，再清空编号集合。
  for (auto &&t : register_time_events) center->delete_time_event(t);
  register_time_events.clear();
  // 独立取消连接检查定时器，零值表示无需再取消。
  if (last_tick_id) {
    center->delete_time_event(last_tick_id);
    last_tick_id = 0;
  }
  // 只有持有实际端点时才需要撤销监听并关闭。
  if (cs) {
    center->delete_file_event(cs.fd(), EVENT_READABLE | EVENT_WRITABLE);
    // 先停用通信，再释放套接字资源。
    cs.shutdown();
    cs.close();
  }
}

void AsyncConnection::DelayedDelivery::do_request(uint64_t id)
{
  MessageRef m;
  {
    std::lock_guard<std::mutex> l(delay_lock);
    register_time_events.erase(id);
    if (stop_dispatch)
      return;
    if (delay_queue.empty())
      return;
    m = std::move(delay_queue.front());
    delay_queue.pop_front();
  }
  if (msgr->ms_can_fast_dispatch(*m)) {
    dispatch_queue->fast_dispatch(m);
  } else {
    auto p = m->get_priority();
    dispatch_queue->enqueue(std::move(m), p, conn_id);
  }
}

void AsyncConnection::DelayedDelivery::discard() {
  stop_dispatch = true;
  center->submit_to(center->get_id(),
                    [this]() mutable {
                      std::lock_guard<std::mutex> l(delay_lock);
                      while (!delay_queue.empty()) {
                        {
                          auto& m = delay_queue.front();
                          dispatch_queue->dispatch_throttle_release(
                            m->get_dispatch_throttle_size());
                        }
                        delay_queue.pop_front();
                      }
                      for (auto i : register_time_events)
                        center->delete_time_event(i);
                      register_time_events.clear();
                      stop_dispatch = false;
                    },
                    true);
}

void AsyncConnection::DelayedDelivery::flush() {
  stop_dispatch = true;
  center->submit_to(
      center->get_id(), [this] () mutable {
    std::lock_guard<std::mutex> l(delay_lock);
    for (; !delay_queue.empty(); delay_queue.pop_front()) {
      auto& m = delay_queue.front();
      if (msgr->ms_can_fast_dispatch(*m)) {
        dispatch_queue->fast_dispatch(m);
      } else {
        auto p = m->get_priority();
        dispatch_queue->enqueue(std::move(m), p, conn_id);
      }
    }
    for (auto i : register_time_events)
      center->delete_time_event(i);
    register_time_events.clear();
    stop_dispatch = false;
  }, true);
}

// 保活发送与普通消息共享协议的写事件调度。
void AsyncConnection::send_keepalive()
{
  protocol->send_keepalive();
}

// 在连接锁内直接停止协议，不等待待确认队列排空。
void AsyncConnection::mark_down()
{
  std::lock_guard<std::mutex> l(lock);
  ldout(async_msgr->cct, 1) << __func__ << dendl;
  protocol->stop();
}

// 先驱动协议发送，再检查是否已满足平滑关闭条件。
void AsyncConnection::handle_write()
{
  ldout(async_msgr->cct, 10) << __func__ << dendl;
  // 协议写事件自行管理锁，返回后再取得连接锁检查最新阶段。
  protocol->write_event();

  std::lock_guard<std::mutex> l(lock);
  // 普通写事件无需进行关闭检查。
  if (state == STATE_SHUTTING_DOWN) {
    // 按连接锁、写锁的顺序取得待发送和待确认队列的一致状态。
    std::unique_lock<std::mutex> wl(write_lock);
    // 既无待编码消息和积压字节，又无协议保留的待确认消息才能结束。
    if (!protocol->is_queued() && protocol->sent_queue_empty()) {
      ldout(async_msgr->cct, 10) << __func__ << ": all messages sent and acked, tearing down." << dendl;
      // 停止协议会再次取写锁，调用前必须先释放。
      wl.unlock();
      protocol->stop();
      // 停止后把重置通知交给分发队列，不在写事件中调用业务处理器。
      dispatch_queue->queue_reset(this);
    }
  }
}

// 在事件线程恢复先前因短写挂起的协议步骤。
void AsyncConnection::handle_write_callback() {
  // 持连接锁更新活动时间并串行推进后续协议状态。
  std::lock_guard<std::mutex> l(lock);
  last_active = ceph::coarse_mono_clock::now();
  recv_start_time = ceph::mono_clock::now();
  // 在写锁下复查回调，排队后可能已被故障或停止路径清除。
  write_lock.lock();
  if (writeCallback) {
    // 移出回调确保只消费一次，释放写锁后允许回调继续写入。
    auto callback = std::move(writeCallback);
    write_lock.unlock();
    // 零只表示挂起的输出已排空，没有对端业务结果。
    callback(0);
    return;
  }
  write_lock.unlock();
}

// 停止连接，并按调用者要求决定是否投递一次重置通知。
void AsyncConnection::stop(bool queue_reset) {
  lock.lock();
  // 在协议改变状态前记录通知条件，已关闭连接不重复通知。
  bool need_queue_reset = (state != STATE_CLOSED) && queue_reset;
  protocol->stop();
  // 退出连接临界区后再向分发队列提交事件。
  lock.unlock();
  if (need_queue_reset) dispatch_queue->queue_reset(this);
}

// 启动有期限的平滑关闭，由写处理器或超时路径收尾。
void AsyncConnection::shutdown()
{
  {
    std::lock_guard<std::mutex> l(lock);
    // 重复调用不重新计算排空期限，也不重复投递写事件。
    if (state == STATE_CLOSED || state == STATE_SHUTTING_DOWN)
      return;

    ldout(async_msgr->cct, 10) << __func__ << " gracefully" << dendl;
    // 先拒绝新发送并记录起点，再让协议调度剩余输出。
    state = STATE_SHUTTING_DOWN;
    shutdown_start = ceph::coarse_mono_clock::now();
    protocol->shutdown();

    // Safely re-arm the timer inside the EventCenter's thread to avoid
    // triggering ceph_assert(in_thread()). Capture a reference to 'this'
    // so the connection stays alive until the lambda executes.
    // 强引用保证异步重设定时器之前连接对象仍然存在。
    AsyncConnectionRef conn = this;
    center->submit_to(center->get_id(), [conn]() {
      // 回到事件线程后重新加锁，写处理器可能已完成关闭。
      std::lock_guard<std::mutex> l(conn->lock);
      if (conn->state != STATE_SHUTTING_DOWN) return;

      // 用关闭期限替换原有的建连或空闲检查。
      if (conn->last_tick_id) {
        conn->center->delete_time_event(conn->last_tick_id);
      }

      // 将信使配置的毫秒数换成事件中心接收的微秒数。
      uint64_t timeout = (uint64_t)conn->async_msgr->get_shutdown_timeout().count() * 1000ull;
      conn->last_tick_id = conn->center->create_time_event(timeout, conn->tick_handler);
    }, /* always_async = */ true);
  }
  // 清掉本连接当前仍在队列里的消息，已进入分发器的工作无法撤回。
  dispatch_queue->discard_queue(conn_id); /* drop all subsequent messages */
}

// 清理任务在事件线程执行，此时不再需要常驻回调持有连接。
void AsyncConnection::cleanup() {
  // 先取消事件来源，再删除事件中心曾引用的处理器。
  shutdown_socket();
  delete read_handler;
  delete write_handler;
  delete write_callback_handler;
  delete wakeup_handler;
  delete tick_handler;
  if (delay_state) {
    delete delay_state;
    delay_state = NULL;
  }
}

// 协议定时等待结束后，从当前连接状态继续。
void AsyncConnection::wakeup_from(uint64_t id)
{
  // 在锁内摘除已触发编号，避免关闭路径重复取消。
  lock.lock();
  register_time_events.erase(id);
  // 先解锁再进入自行获取连接锁的处理函数。
  lock.unlock();
  process();
}

// 按关闭、未就绪和已就绪三个阶段分别执行期限检查。
void AsyncConnection::tick(uint64_t id)
{
  auto now = ceph::coarse_mono_clock::now();
  ldout(async_msgr->cct, 20) << __func__ << " last_id=" << last_tick_id
                             << " last_active=" << last_active << dendl;
  // 与重连和停止串行判断，避免在错误阶段重设定时器。
  std::lock_guard<std::mutex> l(lock);
  // 排空中的连接优先检查关闭期限，即使协议仍然可写。
  if (state == STATE_SHUTTING_DOWN) {
    auto since = now - shutdown_start;
    auto timeout = async_msgr->get_shutdown_timeout();
    // 超过期限后交给协议故障路径终止排空。
    if (since >= timeout) {
      ldout(async_msgr->cct, 1) << __func__ << " shutdown timeout reached, faulting!" << dendl;
      protocol->fault();
      return;
    }

    // 提前唤醒只补足原期限剩余的微秒数。
    uint64_t left = std::chrono::duration_cast<std::chrono::microseconds>(timeout - since).count();
    last_tick_id = center->create_time_event(left, tick_handler);
    return;
  }
  // 当前事件已经消费，后续只有需要继续检查时才登记新编号。
  last_tick_id = 0;
  // 协议尚未就绪时按本轮建连起点判断，包括握手时间。
  if (!is_connected()) {
    if (connect_timeout_us <=
        (uint64_t)std::chrono::duration_cast<std::chrono::microseconds>
          (now - last_connect_started).count()) {
      ldout(async_msgr->cct, 1) << __func__ << " see no progress in more than "
                                << connect_timeout_us
                                << " us during connecting to "
                                << target_addr << ", fault."
                                << dendl;
      // 就绪超时交给协议恢复，同时单独记录超时原因。
      protocol->fault();
      labeled_logger->inc(l_msgr_connection_ready_timeouts);
    } else {
      // 未到期限时按完整的建连间隔再次检查。
      last_tick_id = center->create_time_event(connect_timeout_us, tick_handler);
    }
  } else {
    // 已就绪时以最近活动为基准换算空闲微秒数。
    auto idle_period = std::chrono::duration_cast<std::chrono::microseconds>
      (now - last_active).count();
    // 空闲时间严格超过上限才报错，优先于确认停滞检查。
    if (inactive_timeout_us < (uint64_t)idle_period) {
      ldout(async_msgr->cct, 1) << __func__ << " idle (" << idle_period
                                << ") for more than " << inactive_timeout_us
                                << " us, fault."
                                << dendl;
      protocol->fault();
      labeled_logger->inc(l_msgr_connection_idle_timeouts);
    // 非零配置才查询协议，第二版检查是否仍有消息积压且确认长期未推进。
    } else if (stall_timeout_us &&
               protocol->is_stalled(now,
                                    std::chrono::microseconds(stall_timeout_us))) {
      ldout(async_msgr->cct, 0) << __func__ << " no message acknowledged for "
                                << "more than " << stall_timeout_us
                                << " us with messages outstanding, fault"
                                << dendl;
      // 即使连接仍有活动，确认停滞也可触发协议恢复。
      protocol->fault();
      labeled_logger->inc(l_msgr_connection_stall_timeouts);
    } else {
      // 本轮未超时时按空闲和停滞配置计算下次检查间隔。
      last_tick_id = center->create_time_event(tick_interval_us(), tick_handler);
    }
  }
}

void AsyncConnection::dump(Formatter *f, bool tcp_info) {
  std::lock_guard<std::mutex> l(lock);

  f->open_object_section("async_connection");
  f->dump_string("state", get_state_name(state));
  f->dump_unsigned("messenger_nonce", async_msgr->get_nonce());

  f->open_object_section("status");
  f->dump_bool("connected", is_connected());
  f->dump_bool("loopback", is_loopback);
  f->close_section();  // status

  if (cs) {
    f->dump_int("socket_fd", cs.fd());
    if (!tcp_info || !dump_tcp_info(cs.fd(), f)) {
      f->dump_null("tcp_info");
    }
  } else {
    f->dump_null("socket_fd");
    f->dump_null("tcp_info");
  }
  f->dump_int("conn_id", conn_id);

  f->open_object_section("peer");
  f->dump_object("entity_name", get_peer_entity_name());
  f->dump_string("type", ceph_entity_type_name(get_peer_type()));
  f->dump_int("id", get_peer_id());
  f->dump_int("global_id", get_peer_global_id());
  f->open_object_section("addr");
  peer_addrs->dump(f);
  f->close_section();  // addr
  f->close_section();  // peer

  f->dump_string("last_connect_started_ago",
                 ceph::timespan_str(ceph::coarse_mono_clock::now() -
                                    last_connect_started));
  f->dump_string(
      "last_active_ago",
      fmt::format("{}", ceph::timespan_str(ceph::coarse_mono_clock::now() -
                                           last_active)));
  f->dump_string("recv_start_time_ago",
                 fmt::format("{}", ceph::timespan_str(ceph::mono_clock::now() -
                                                      recv_start_time)));
  f->dump_unsigned("last_tick_id", last_tick_id);
  f->dump_object("socket_addr", socket_addr);
  f->dump_object("target_addr", target_addr);
  f->dump_int("port", port);
  f->open_object_section("protocol");
  if (protocol) {
    protocol->dump(f);
  } else {
    f->dump_null("null");
  }
  f->close_section();  // protocol
  f->dump_int("worker_id", worker ? worker->id : -1);
  f->close_section();  // async_connection
}
