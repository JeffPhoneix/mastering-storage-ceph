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

#ifndef CEPH_MSG_ASYNCCONNECTION_H
#define CEPH_MSG_ASYNCCONNECTION_H

#include <algorithm>
#include <atomic>
#include <climits>
#include <deque>
#include <list>
#include <mutex>
#include <map>
#include <set>
#include <functional>
#include <optional>

#include "common/ceph_time.h"
#include "common/perf_counters.h"
#include "include/buffer.h"
#include "msg/Connection.h"
#include "msg/Messenger.h"

#include "Event.h"
#include "Stack.h"

class AsyncMessenger;
class DispatchQueue;
class Worker;
class Protocol;

// 系统允许至少 1024 个向量时取上限的四分之一，较小上限则原样保留。
static const int ASYNC_IOV_MAX = (IOV_MAX >= 1024 ? IOV_MAX / 4 : IOV_MAX);

/*
 * AsyncConnection maintains a logic session between two endpoints. In other
 * word, a pair of addresses can find the only AsyncConnection. AsyncConnection
 * will handle with network fault or read/write transactions. If one file
 * descriptor broken, AsyncConnection will maintain the message queue and
 * sequence, try to reconnect peer endpoint.
 */
// 一个逻辑连接持有协议实例，重连时可以更换底层套接字。
class AsyncConnection : public Connection {
  // 读满或失败时同步返回，只有缺字节时才保存续读回调。
  ssize_t read(unsigned len, char *buffer,
               std::function<void(char *, ssize_t)> callback);
  // 同一请求反复传入原始指针和总长度，返回值为尚缺字节数或负错误。
  ssize_t read_until(unsigned needed, char *p);
  // 直接从套接字取数，暂不可读返回零，对端关闭返回负值。
  ssize_t read_bulk(char *buf, unsigned len);

  // 接管缓冲链并尝试写出，more 提示后面还有数据。
  ssize_t write(ceph::buffer::list &bl, std::function<void(ssize_t)> callback,
                bool more=false);
  // 只能在所属事件线程推进发送，返回整条输出链剩余的字节数。
  ssize_t _try_send(bool more=false);

  // 设置主动握手起点，再把实际建连交给事件线程。
  void _connect();
  // 协议决定终止后注销连接，资源清理由事件线程接手。
  void _stop();
  // 清除本轮传输状态，消息级重发由协议层决定。
  void fault();
  void inject_delay();
  bool inject_network_congestion() const;
  bool inject_blackhole();
  // how often tick() runs once the connection is up
  // 启用停滞检测时，检查间隔最多取停滞期限的一半，单位为微秒。
  uint64_t tick_interval_us() const {
    return stall_timeout_us ? std::min(inactive_timeout_us, stall_timeout_us / 2)
                            : inactive_timeout_us;
  }

  // 这里只检查已编码字节，协议队列里还可能有未编码消息。
  bool is_queued() const;
  // 取消协议唤醒和超时检查后再关闭套接字。
  void shutdown_socket();

   /**
   * The DelayedDelivery is for injecting delays into Message delivery off
   * the socket. It is only enabled if delays are requested, and if they
   * are then it pulls Messages off the DelayQueue and puts them into the
   * AsyncMessenger event queue.
   */
  class DelayedDelivery : public EventCallback {
    std::set<uint64_t> register_time_events; // need to delete it if stop
    std::deque<MessageRef> delay_queue;
    std::mutex delay_lock;
    AsyncMessenger *msgr;
    EventCenter *center;
    DispatchQueue *dispatch_queue;
    uint64_t conn_id;
    std::atomic_bool stop_dispatch;

   public:
    explicit DelayedDelivery(AsyncMessenger *omsgr, EventCenter *c,
                             DispatchQueue *q, uint64_t cid)
      : msgr(omsgr), center(c), dispatch_queue(q), conn_id(cid),
        stop_dispatch(false) { }
    ~DelayedDelivery() override {
      ceph_assert(register_time_events.empty());
      ceph_assert(delay_queue.empty());
    }
    void set_center(EventCenter *c) { center = c; }
    void do_request(uint64_t id) override;
    void queue(double delay_period, MessageRef&& m) {
      std::lock_guard<std::mutex> l(delay_lock);
      delay_queue.push_back(std::move(m));
      register_time_events.insert(center->create_time_event(delay_period*1000000, this));
    }
    void discard();
    bool ready() const { return !stop_dispatch && delay_queue.empty() && register_time_events.empty(); }
    void flush();
  } *delay_state;

private:
  FRIEND_MAKE_REF(AsyncConnection);
  // 工作者决定事件归属，本地回环优先于协议版本选择。
  AsyncConnection(CephContext *cct, AsyncMessenger *m, DispatchQueue *q,
		  Worker *w, bool is_msgr2, bool local);
  // 最后一个引用释放前应已清理事件回调。
  ~AsyncConnection() override;
  // 注销标志提示地址表查找者去待回收集合核实。
  bool unregistered = false;
public:
  void maybe_start_delay_thread();

  std::ostream& _conn_prefix(std::ostream *_dout);

  // 以协议是否就绪为准，底层建连成功只完成第一步。
  bool is_connected() override;

  // Only call when AsyncConnection first construct
  // 保留完整对端地址向量，另用选定的单个目标发起连接。
  void connect(const entity_addrvec_t& addrs, int type, entity_addr_t& target);

  // Only call when AsyncConnection first construct
  // 接管已接受的套接字，握手前只能使用传入的临时对端地址。
  void accept(ConnectedSocket socket,
	      const entity_addr_t &listen_addr,
	      const entity_addr_t &peer_addr);

  // 请求协议发送保活，返回时无需等对端回应。
  void send_keepalive() override;
  // 直接要求协议停止，不在此接口额外排入重置通知。
  void mark_down() override;
  // 允许后续故障按有损策略处理。
  void mark_disposable() override {
    // 与连接状态切换互斥地修改本连接的策略副本。
    std::lock_guard<std::mutex> l(lock);
    policy.lossy = true;
  }

  // 返回当前连接选中的地址，可能随对端身份交换更新。
  entity_addr_t get_peer_socket_addr() const override {
    return target_addr;
  }

  // 返回协议协商出的连接保护模式。
  int get_con_mode() const override;

  // 供地址表查找快速判断是否需要尝试延迟删除。
  bool is_unregistered() const {
    return unregistered;
  }

  // 由信使登记待回收引用后设置，地址表此时仍可能包含该对象。
  void unregister() {
    unregistered = true;
  }

 private:
  // 这里记录套接字和关闭阶段，握手细节由各版本协议单独维护。
  enum {
    // 尚未安排主动建连或被动接收。
    STATE_NONE,
    // 下一次处理事件时创建出站套接字。
    STATE_CONNECTING,
    // 已发起非阻塞连接，等待查询最终结果。
    STATE_CONNECTING_RE,
    // 已接收新套接字，等待注册可读事件。
    STATE_ACCEPTING,
    // 传输通道已建立，可以推进握手或读取消息。
    STATE_CONNECTION_ESTABLISHED,
    // 拒绝新发送，等待已排队数据和待确认消息排空。
    STATE_SHUTTING_DOWN,
    // 逻辑连接终止，事件资源可能仍在等待回收。
    STATE_CLOSED
  };

  // 预读窗口至少为 512 字节。
  static const uint32_t TCP_PREFETCH_MIN_SIZE;
  static const char *get_state_name(int state) {
      const char* const statenames[] = {"STATE_NONE",
                                        "STATE_CONNECTING",
                                        "STATE_CONNECTING_RE",
                                        "STATE_ACCEPTING",
                                        "STATE_CONNECTION_ESTABLISHED",
                                        "STATE_SHUTTING_DOWN",
                                        "STATE_CLOSED"};
      return statenames[state];
  }

  // 借用所属信使以取得策略、身份并登记注销。
  AsyncMessenger *async_msgr;
  // 分发队列分配的分类编号，用于按连接撤销排队消息。
  uint64_t conn_id;
  // 所属工作者的收发和连接计数器。
  PerfCounters *logger;
  // 按超时原因记录连接失效次数。
  PerfCounters *labeled_logger;
  // 由事件处理和停止路径共同检查的连接阶段。
  int state;
  // 当前传输端点，重连前先撤销旧端点的事件。
  ConnectedSocket cs;
  // 初值为负，旧版协议在握手中记录端口。
  int port;
public:
  // 按对端类型选择的策略，控制故障恢复和收发限流。
  Messenger::Policy policy;
protected:
  // 接管消息引用并选择本地投递或协议发送。
  int send_msg(MessageRef&& m) override;
private:

  // 借用信使的分发队列，承接消息和连接状态通知。
  DispatchQueue *dispatch_queue;

  // lockfree, only used in own thread
  // 保留网络后端尚未消耗的已编码字节。
  ceph::buffer::list outgoing_bl;
  // 标记是否为剩余输出注册了可写事件。
  bool open_write = false;

  // 保护协议发送队列和写完成回调，关闭检查先取连接锁再取此锁。
  std::mutex write_lock;

  // 串行推进连接状态、续读和超时处理，协议快速分发时可暂时释放。
  std::mutex lock;
  // 建连、可读事件和重新调度共用同一处理入口。
  EventCallbackRef read_handler;
  // 可写通知和协议主动唤醒都从这里继续发送。
  EventCallbackRef write_handler;
  // 字节排空后单独调度，避免在发送临界区内执行协议回调。
  EventCallbackRef write_callback_handler;
  // 退避或限流等待结束后恢复协议处理。
  EventCallbackRef wakeup_handler;
  // 按当前阶段检查就绪、空闲、停滞或关闭期限。
  EventCallbackRef tick_handler;
  // 两倍窗口允许短读后再追加一次完整预读。
  char *recv_buf;
  // 单次预读的字节上限。
  uint32_t recv_max_prefetch;
  // 下一段未消费数据的起始下标。
  uint32_t recv_start;
  // 预读有效区间的右开边界。
  uint32_t recv_end;
  // 记录尚未触发的协议定时事件，以便断开时逐一取消。
  std::set<uint64_t> register_time_events; // need to delete it if stop
  // 本轮主动建连的单调时钟起点。
  ceph::coarse_mono_clock::time_point last_connect_started;
  // 空闲检测使用的最近活动时间，与确认进度分开记录。
  ceph::coarse_mono_clock::time_point last_active;
  // 当前接收阶段的耗时统计起点。
  ceph::mono_clock::time_point recv_start_time;
  // 开始排空时计时，重复检查不延长关闭期限。
  ceph::coarse_mono_clock::time_point shutdown_start;
  // 当前超时检查的事件编号，零表示没有登记的检查。
  uint64_t last_tick_id = 0;
  // 等待协议就绪的期限，单位为微秒。
  const uint64_t connect_timeout_us;
  // 已就绪连接的空闲上限，单位为微秒。
  const uint64_t inactive_timeout_us;
  // 等待确认取得进展的微秒数，零关闭这项检查。
  const uint64_t stall_timeout_us;
  bool blackholed = false;  // ms_inject_blackhole_lossless

  // Tis section are temp variables used by state transition

  // Accepting state
  // 构造时传入的版本标志，回环实际使用专用协议。
  bool msgr2 = false;
  // 接收入站连接的本端地址，提供筛选对端地址的地址族。
  entity_addr_t socket_addr;  ///< local socket addr
  // 主动建连使用的目标，入站握手后可改为对端通告地址。
  entity_addr_t target_addr;  ///< which of the peer_addrs we're connecting to (as clienet) or should reconnect to (as peer)

  // 在对端通告中寻找同地址族且非旧版的重连目标。
  entity_addr_t _infer_target_addr(const entity_addrvec_t& av);

  // used only by "read_until"
  // 本次定长读取已经填入目标缓冲区的字节数。
  uint64_t state_offset;
  // 持有本连接负载计数的网络工作者。
  Worker *worker;
  // 负责注册套接字和运行回调的事件中心。
  EventCenter *center;

  // 独占协议状态机，保存握手、消息序号和确认状态。
  std::unique_ptr<Protocol> protocol;

  // 异步写排空时恢复协议步骤，停止时可被撤销。
  std::function<void(ssize_t)> writeCallback;
  // 续读结束时接收原缓冲区和完成状态。
  std::function<void(char *, ssize_t)> readCallback;
  // 有值表示存在未完成读取，保存的是请求总字节数。
  std::optional<unsigned> pendingReadLen;
  // 借用协议提供的目标内存，续读期间必须保持有效。
  char *read_buffer;

 public:
  // used by eventcallback
  // 推进协议发送并检查能否完成平滑关闭。
  void handle_write();
  // 取走挂起的写回调后释放写锁再调用。
  void handle_write_callback();
  // 根据连接阶段继续建连、续读或驱动协议。
  void process();
  // 消费指定定时事件后重新进入处理循环。
  void wakeup_from(uint64_t id);
  // 按连接所处阶段决定报错还是重设定时器。
  void tick(uint64_t id);
  // 发起有期限的排空，返回时连接可能仍在关闭中。
  void shutdown() override;
  // 立即停止，参数决定是否为尚未关闭的连接排入重置通知。
  void stop(bool queue_reset);
  // 在所属事件中心解除事件对连接的引用。
  void cleanup();
  // 供信使移除连接记录时扣减对应工作者的活动计数。
  PerfCounters *get_perf_counter() {
    return logger;
  }

  // 按实际协议对象判断是否使用第二版协议。
  bool is_msgr2() const override;
  // 仅表示正在排空，已经关闭时返回假。
  bool is_shutdown() const {
    return state == STATE_SHUTTING_DOWN;
  }

  void dump(Formatter* f, bool tcp_info);

  // 协议实现直接访问连接的缓冲区、锁和事件入口。
  friend class Protocol;
  friend class ProtocolV1;
  friend class ProtocolV2;
}; /* AsyncConnection */

// 回调和连接表各自持有强引用，注销与析构可以分离。
using AsyncConnectionRef = ceph::ref_t<AsyncConnection>;

#endif
